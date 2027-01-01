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
import com.google.common.collect.Iterables;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.DiscretePredicates;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.SimplePlanRewriter.RewriteContext;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.isOptimizeMetadataQueries;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;

/**
 * Converts cardinality-insensitive aggregations (max, min, "distinct") over partition keys
 * into simple metadata queries
 */
public final class MetadataQueries
{
    private static final Set<CatalogSchemaFunctionName> ALLOWED_FUNCTIONS = ImmutableSet.<CatalogSchemaFunctionName>builder()
            .add(builtinFunctionName("max"))
            .add(builtinFunctionName("min"))
            .add(builtinFunctionName("approx_distinct"))
            .build();

    private MetadataQueries() {}

    /**
     * Reads the values of the partition keys from the metadata instead of the table.
     *
     * @param node the aggregation or distinct limit
     * @param tableProperties the properties of the table that a handle stands for
     */
    public static Optional<PlanNode> replaceTableScan(
            PlanNode node,
            Metadata metadata,
            Session session,
            PlanNodeIdAllocator idAllocator,
            Function<TableHandle, TableProperties> tableProperties)
    {
        if (!isOptimizeMetadataQueries(session)) {
            return Optional.empty();
        }
        // supported functions are only MIN/MAX/APPROX_DISTINCT or distinct aggregates
        if (node instanceof AggregationNode aggregationNode && !aggregationNode.getAggregations().values().stream()
                .allMatch(aggregation -> aggregation.isDistinct() || ALLOWED_FUNCTIONS.contains(aggregation.getResolvedFunction().signature().getName()))) {
            return Optional.empty();
        }
        return findTableScan(getOnlyElement(node.getSources()))
                .flatMap(tableScan -> readPartitions(tableScan, metadata, session, idAllocator, tableProperties))
                .map(values -> SimplePlanRewriter.rewriteWith(new Replacer(values), node));
    }

    private static Optional<ValuesNode> readPartitions(
            TableScanNode tableScan,
            Metadata metadata,
            Session session,
            PlanNodeIdAllocator idAllocator,
            Function<TableHandle, TableProperties> tableProperties)
    {
        ImmutableMap.Builder<Symbol, Type> typesBuilder = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, ColumnHandle> columnBuilder = ImmutableMap.builder();

        List<Symbol> inputs = tableScan.getOutputSymbols();
        if (inputs.isEmpty()) {
            return Optional.empty();
        }
        for (Symbol symbol : inputs) {
            ColumnHandle column = tableScan.getAssignments().get(symbol);
            ColumnMetadata columnMetadata = metadata.getColumnMetadata(session, tableScan.getTable(), column);

            typesBuilder.put(symbol, columnMetadata.getType());
            columnBuilder.put(symbol, column);
        }

        Map<Symbol, ColumnHandle> columns = columnBuilder.buildOrThrow();
        Map<Symbol, Type> types = typesBuilder.buildOrThrow();

        // Materialize the list of partitions and replace the TableScan node
        // with a Values node
        TableProperties layout = tableProperties.apply(tableScan.getTable());
        if (layout.getDiscretePredicates().isEmpty()) {
            return Optional.empty();
        }
        DiscretePredicates predicates = layout.getDiscretePredicates().get();

        // the optimization is only valid if the aggregation node only relies on partition keys
        if (!predicates.getColumns().containsAll(columns.values())) {
            return Optional.empty();
        }

        ImmutableList.Builder<Expression> rowsBuilder = ImmutableList.builder();
        for (TupleDomain<ColumnHandle> domain : predicates.getPredicates()) {
            if (!domain.isNone()) {
                Map<ColumnHandle, NullableValue> entries = TupleDomain.extractFixedValues(domain).get();

                ImmutableList.Builder<Expression> rowBuilder = ImmutableList.builder();
                // for each input column, add a literal expression using the entry value
                for (Symbol input : inputs) {
                    ColumnHandle column = columns.get(input);
                    Type type = types.get(input);
                    NullableValue value = entries.get(column);
                    if (value == null) {
                        // partition key does not have a single value, so bail out to be safe
                        return Optional.empty();
                    }
                    rowBuilder.add(new Constant(type, value.getValue()));
                }
                rowsBuilder.add(new Row(rowBuilder.build()));
            }
        }

        // replace the tablescan node with a values node
        return Optional.of(new ValuesNode(idAllocator.getNextId(), inputs, rowsBuilder.build()));
    }

    private static Optional<TableScanNode> findTableScan(PlanNode source)
    {
        while (true) {
            // allow any chain of linear transformations
            if (source instanceof MarkDistinctNode ||
                    source instanceof FilterNode ||
                    source instanceof LimitNode ||
                    source instanceof TopNNode ||
                    source instanceof SortNode) {
                source = source.getSources().get(0);
            }
            else if (source instanceof ProjectNode project) {
                // verify projections are deterministic
                if (!Iterables.all(project.getAssignments().expressions(), DeterminismEvaluator::isDeterministic)) {
                    return Optional.empty();
                }
                source = project.getSource();
            }
            else if (source instanceof TableScanNode tableScanNode) {
                return Optional.of(tableScanNode);
            }
            else {
                return Optional.empty();
            }
        }
    }

    private static class Replacer
            extends SimplePlanRewriter<Void>
    {
        private final ValuesNode replacement;

        private Replacer(ValuesNode replacement)
        {
            this.replacement = replacement;
        }

        @Override
        public PlanNode visitTableScan(TableScanNode node, RewriteContext<Void> context)
        {
            return replacement;
        }
    }
}
