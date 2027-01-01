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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.cost.TaskCountEstimator;
import io.trino.metadata.Metadata;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.analysis.TablePartitionings;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.TaskInput.WholeGroups;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.LogicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableScan;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static java.util.Objects.requireNonNull;

/**
 * Adds scans to a {@link CascadesMemo} that read a bucketed table where its buckets are, so that a join or
 * an aggregation on the bucketing columns does not need an exchange.
 * <p>
 * A connector only offers a partitioning for a list of columns that it is asked for. This class therefore
 * looks at all operators that group rows, and asks for the columns that they group on. The bucket counts
 * of two tables can be different, and some connectors are then able to read both with a common one.
 */
public final class PartitionedScans
{
    private final Metadata metadata;
    private final TablePartitionings tablePartitionings;
    private final Session session;
    private final CascadesMemo memo;
    private final SymbolTable symbols;

    public PartitionedScans(
            Metadata metadata,
            NodePartitioningManager nodePartitioningManager,
            TaskCountEstimator taskCountEstimator,
            Session session,
            CascadesMemo memo,
            SymbolTable symbols)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.tablePartitionings = new TablePartitionings(nodePartitioningManager, taskCountEstimator);
        this.session = requireNonNull(session, "session is null");
        this.memo = requireNonNull(memo, "memo is null");
        this.symbols = requireNonNull(symbols, "symbols is null");
    }

    /**
     * Adds the scans, and returns the partitionings they have. The groups must have been explored.
     */
    public List<Hash> addScans()
    {
        List<Scan> scans = findScans();
        List<PartitionedScan> partitionedScans = Stream.concat(
                        scans.stream().flatMap(scan -> partitionedScan(scan, scan.node()).stream()),
                        findPartitioningColumns(scans).stream().flatMap(columns -> partition(columns, Optional.empty()).stream()))
                .collect(toImmutableList());
        Map<ScanPartitioning, TableScanNode> nodes = Stream.concat(partitionedScans.stream(), withCommonFunctions(partitionedScans))
                .collect(toImmutableMap(PartitionedScan::partitioning, PartitionedScan::node, (first, _) -> first));
        nodes.forEach((partitioning, node) -> memo.addPhysicalExpression(new PhysicalTableScan(node, partitioning.distribution()), partitioning.scan().group()));
        return nodes.keySet().stream()
                .map(ScanPartitioning::distribution)
                .distinct()
                .collect(toImmutableList());
    }

    private List<Scan> findScans()
    {
        return memo.groups().stream()
                .flatMap(group -> group.logicalExpressions().intStream()
                        .mapToObj(expression -> memo.expression(expression).operator())
                        .filter(LogicalTableScan.class::isInstance)
                        .map(LogicalTableScan.class::cast)
                        .map(scan -> new Scan(group.id(), scan.node())))
                .collect(toImmutableList());
    }

    /**
     * Returns the lists of columns that a partitioning of a table would be useful for.
     */
    private Set<ScanColumns> findPartitioningColumns(List<Scan> scans)
    {
        Int2ObjectMap<Scan> scanBySymbol = new Int2ObjectOpenHashMap<>();
        scans.forEach(scan -> scan.node().getOutputSymbols().forEach(symbol -> scanBySymbol.put(symbols.id(symbol), scan)));
        SymbolSet scanSymbols = SymbolSet.copyOf(scanBySymbol.keySet());

        Set<ScanColumns> result = new LinkedHashSet<>();
        // Many join orders group the same input by the same keys
        Set<GroupedInput> seen = new HashSet<>();
        for (Group group : memo.groups()) {
            for (int id : group.logicalExpressions()) {
                GroupExpression expression = memo.expression(id);
                List<IntImmutableList> keys = groupedKeys((LogicalOperator) expression.operator());
                for (int input = 0; input < keys.size(); input++) {
                    Group inputGroup = memo.group(expression.inputGroups().getInt(input));
                    if (seen.add(new GroupedInput(inputGroup.id(), keys.get(input)))) {
                        result.addAll(scanColumns(keys.get(input), inputGroup.properties().constraints(), scanSymbols, scanBySymbol));
                    }
                }
            }
        }
        return result;
    }

    /**
     * Returns the keys by which an operator can group the rows of its first inputs.
     */
    private static List<IntImmutableList> groupedKeys(LogicalOperator operator)
    {
        return switch (operator) {
            case LogicalJoin join -> ImmutableList.of(join.leftKeys(), join.rightKeys());
            case LogicalMarkIn(int sourceKey, _, _) -> ImmutableList.of(IntImmutableList.of(sourceKey));
            case LogicalAggregation aggregation -> ImmutableList.of(aggregation.groupingKeys());
            case LogicalTopNRanking ranking when !ranking.partial() && !ranking.partitionBy().isEmpty() -> ImmutableList.of(ranking.partitionBy());
            case LogicalOpaque opaque -> opaque.taskInput() instanceof WholeGroups(IntImmutableList keys) ? ImmutableList.of(keys) : ImmutableList.of();
            case LogicalTableWriter writer -> writer.acceptedDistribution().stream().map(Hash::keys).collect(toImmutableList());
            case LogicalTableScan _, LogicalValues _, LogicalOpaqueLeaf _, LogicalFilter _, LogicalSecurityBarrier _, LogicalProject _, LogicalSpatialJoin _, LogicalTopN _, LogicalLimit _, LogicalUnion _, LogicalOutput _, LogicalGroupId _, LogicalTopNRanking _, LogicalDistinctLimit _ -> ImmutableList.of();
        };
    }

    /**
     * Returns the columns that hold the values of the keys, for each scan that has any. Rows that are partitioned
     * on some of the keys are grouped as well, so this also returns every column by itself.
     */
    private static List<ScanColumns> scanColumns(IntImmutableList keys, RowConstraints constraints, SymbolSet scanSymbols, Int2ObjectMap<Scan> scanBySymbol)
    {
        Map<Scan, IntArrayList> columnsByScan = new LinkedHashMap<>();
        for (int key : keys) {
            SymbolSet columns = constraints.equivalences().equivalentTo(key).intersect(scanSymbols);
            Set<Scan> scansWithKey = new HashSet<>();
            for (int column = columns.next(0); column >= 0; column = columns.next(column + 1)) {
                Scan scan = scanBySymbol.get(column);
                if (scansWithKey.add(scan)) {
                    columnsByScan.computeIfAbsent(scan, _ -> new IntArrayList()).add(column);
                }
            }
        }
        ImmutableList.Builder<ScanColumns> result = ImmutableList.builder();
        columnsByScan.forEach((scan, columns) -> {
            IntImmutableList distinctColumns = new IntImmutableList(columns.intStream().distinct().toArray());
            result.add(new ScanColumns(scan, distinctColumns));
            if (distinctColumns.size() > 1) {
                distinctColumns.forEach(column -> result.add(new ScanColumns(scan, IntImmutableList.of(column))));
            }
        });
        return result.build();
    }

    /**
     * Returns additional scans for tables with different functions, if a common function works for both.
     */
    private Stream<PartitionedScan> withCommonFunctions(List<PartitionedScan> scans)
    {
        List<PartitioningHandle> functions = scans.stream()
                .map(PartitionedScan::function)
                .distinct()
                .collect(toImmutableList());
        return scans.stream()
                .flatMap(scan -> functions.stream()
                        .filter(function -> !function.equals(scan.function()))
                        .flatMap(function -> metadata.getCommonPartitioning(session, scan.function(), function).stream())
                        .filter(function -> !function.equals(scan.function()))
                        .distinct()
                        .flatMap(function -> partition(scan.columns(), Optional.of(function)).stream()));
    }

    private Optional<PartitionedScan> partition(ScanColumns columns, Optional<PartitioningHandle> function)
    {
        TableScanNode node = columns.scan().node();
        List<ColumnHandle> columnHandles = symbols.symbols(columns.columns()).stream()
                .map(node.getAssignments()::get)
                .collect(toImmutableList());
        return metadata.applyPartitioning(session, node.getTable(), function, columnHandles)
                .map(node::withTableHandle)
                .map(newNode -> tablePartitionings.choosePartitioning(newNode, session, table -> metadata.getTableProperties(session, table)))
                .flatMap(newNode -> partitionedScan(columns.scan(), newNode));
    }

    /**
     * Returns the partitioning of the rows of a scan, or empty if it does not use the partitioning of the
     * table, or does not read all columns of it.
     */
    private Optional<PartitionedScan> partitionedScan(Scan scan, TableScanNode node)
    {
        if (!node.isUseConnectorNodePartitioning()) {
            return Optional.empty();
        }
        Map<ColumnHandle, Symbol> symbolByColumn = ImmutableBiMap.copyOf(node.getAssignments()).inverse();
        return metadata.getTableProperties(session, node.getTable()).getTablePartitioning()
                .filter(partitioning -> !partitioning.partitioningColumns().isEmpty())
                .filter(partitioning -> symbolByColumn.keySet().containsAll(partitioning.partitioningColumns()))
                .map(partitioning -> {
                    IntImmutableList keys = symbols.ids(partitioning.partitioningColumns().stream()
                            .map(symbolByColumn::get)
                            .collect(toImmutableList()));
                    return new PartitionedScan(node, new ScanPartitioning(scan, new Hash(keys, partitioning.partitioningHandle())));
                });
    }

    private record Scan(int group, TableScanNode node)
    {
        private Scan
        {
            requireNonNull(node, "node is null");
        }
    }

    private record GroupedInput(int group, IntImmutableList keys)
    {
        private GroupedInput
        {
            requireNonNull(keys, "keys is null");
        }
    }

    private record ScanColumns(Scan scan, IntImmutableList columns)
    {
        private ScanColumns
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(columns, "columns is null");
        }
    }

    private record ScanPartitioning(Scan scan, Hash distribution)
    {
        private ScanPartitioning
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(distribution, "distribution is null");
        }
    }

    private record PartitionedScan(TableScanNode node, ScanPartitioning partitioning)
    {
        private PartitionedScan
        {
            requireNonNull(node, "node is null");
            requireNonNull(partitioning, "partitioning is null");
        }

        ScanColumns columns()
        {
            return new ScanColumns(partitioning.scan(), partitioning.distribution().keys());
        }

        PartitioningHandle function()
        {
            return partitioning.distribution().function();
        }
    }
}
