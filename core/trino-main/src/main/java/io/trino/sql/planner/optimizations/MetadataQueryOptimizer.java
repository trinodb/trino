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
import com.google.common.collect.Iterables;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.metadata.TableProperties;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.DiscretePredicates;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.lang.invoke.MethodHandle;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.util.MinMaxCompare.comparisonToMinMaxResult;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Objects.requireNonNull;

/**
 * Converts cardinality-insensitive aggregations (max, min, "distinct") over partition keys
 * into simple metadata queries
 */
public class MetadataQueryOptimizer
        implements PlanOptimizer
{
    private static final Set<CatalogSchemaFunctionName> ALLOWED_FUNCTIONS = ImmutableSet.<CatalogSchemaFunctionName>builder()
            .add(builtinFunctionName("max"))
            .add(builtinFunctionName("min"))
            .add(builtinFunctionName("approx_distinct"))
            .build();

    private final PlannerContext plannerContext;

    public MetadataQueryOptimizer(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        if (!SystemSessionProperties.isOptimizeMetadataQueries(context.session())) {
            return plan;
        }
        return SimplePlanRewriter.rewriteWith(new Optimizer(context.session(), plannerContext, context.idAllocator()), plan, null);
    }

    private static class Optimizer
            extends SimplePlanRewriter<Void>
    {
        private final PlanNodeIdAllocator idAllocator;
        private final Session session;
        private final PlannerContext plannerContext;

        private Optimizer(Session session, PlannerContext plannerContext, PlanNodeIdAllocator idAllocator)
        {
            this.session = session;
            this.plannerContext = plannerContext;
            this.idAllocator = idAllocator;
        }

        @Override
        public PlanNode visitDistinctLimit(DistinctLimitNode node, RewriteContext<Void> context)
        {
            return findTableScan(node.getSource())
                    .flatMap(tableScan -> optimize(node, tableScan))
                    .orElseGet(() -> context.defaultRewrite(node));
        }

        @Override
        public PlanNode visitAggregation(AggregationNode node, RewriteContext<Void> context)
        {
            // supported functions are only MIN/MAX/APPROX_DISTINCT or distinct aggregates
            for (Aggregation aggregation : node.getAggregations().values()) {
                if (!ALLOWED_FUNCTIONS.contains(aggregation.getResolvedFunction().signature().getName()) && !aggregation.isDistinct()) {
                    return context.defaultRewrite(node);
                }
            }

            return findTableScan(node.getSource())
                    .flatMap(tableScan -> optimize(node, tableScan))
                    .orElseGet(() -> context.defaultRewrite(node));
        }

        private Optional<PlanNode> optimize(PlanNode node, TableScanNode tableScan)
        {
            boolean reducible = node instanceof AggregationNode aggregation && isReducible(aggregation);
            ImmutableMap.Builder<Symbol, Type> typesBuilder = ImmutableMap.builder();
            ImmutableMap.Builder<Symbol, ColumnHandle> columnBuilder = ImmutableMap.builder();

            List<Symbol> inputs = tableScan.getOutputSymbols();
            if (inputs.isEmpty()) {
                return Optional.empty();
            }
            for (Symbol symbol : inputs) {
                ColumnHandle column = tableScan.getAssignments().get(symbol);
                ColumnMetadata columnMetadata = plannerContext.getMetadata().getColumnMetadata(session, tableScan.getTable(), column);

                typesBuilder.put(symbol, columnMetadata.getType());
                columnBuilder.put(symbol, column);
            }

            Map<Symbol, ColumnHandle> columns = columnBuilder.buildOrThrow();
            Map<Symbol, Type> types = typesBuilder.buildOrThrow();

            // Materialize the list of partitions and replace the TableScan node
            // with a Values node
            TableProperties layout = plannerContext.getMetadata().getTableProperties(session, tableScan.getTable());
            if (layout.getDiscretePredicates().isEmpty()) {
                return Optional.empty();
            }
            DiscretePredicates predicates = layout.getDiscretePredicates().get();

            // the optimization is only valid if the aggregation node only relies on partition keys
            if (!predicates.getColumns().containsAll(columns.values())) {
                return Optional.empty();
            }

            if (reducible) {
                return reduce((AggregationNode) node, columns, predicates).map(PlanNode.class::cast);
            }

            ImmutableList.Builder<Expression> rowsBuilder = ImmutableList.builder();
            for (TupleDomain<ColumnHandle> domain : predicates.getPredicates()) {
                if (!domain.isNone()) {
                    Map<ColumnHandle, NullableValue> entries = TupleDomain.extractFixedValues(domain).orElseThrow();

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
            ValuesNode values = new ValuesNode(idAllocator.getNextId(), inputs, rowsBuilder.build());
            return Optional.of(SimplePlanRewriter.rewriteWith(new Replacer(values), node));
        }

        private static boolean isReducible(AggregationNode node)
        {
            return node.getStep() == SINGLE &&
                    node.hasSingleGlobalAggregation() &&
                    node.getSource() instanceof TableScanNode &&
                    !node.getAggregations().isEmpty() &&
                    node.getAggregations().values().stream().allMatch(aggregation -> {
                        CatalogSchemaFunctionName name = aggregation.getResolvedFunction().signature().getName();
                        return (name.equals(builtinFunctionName("min")) || name.equals(builtinFunctionName("max"))) &&
                                aggregation.getArguments().size() == 1 &&
                                getOnlyElement(aggregation.getArguments()) instanceof Reference &&
                                aggregation.getFilter().isEmpty() &&
                                aggregation.getMask().isEmpty() &&
                                aggregation.getOrderingScheme().isEmpty();
                    });
        }

        private MethodHandle minMaxComparison(Type type, Aggregation aggregation)
        {
            boolean min = aggregation.getResolvedFunction().signature().getName().equals(builtinFunctionName("min"));
            MethodHandle comparison = min ?
                    plannerContext.getTypeOperators().getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL)) :
                    plannerContext.getTypeOperators().getComparisonUnorderedFirstOperator(type, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL));
            return comparisonToMinMaxResult(min, comparison)
                    .asType(methodType(boolean.class, Object.class, Object.class));
        }

        private Optional<ValuesNode> reduce(AggregationNode node, Map<Symbol, ColumnHandle> columns, DiscretePredicates predicates)
        {
            Map<Symbol, MethodHandle> comparisons = node.getAggregations().entrySet().stream()
                    .collect(toImmutableMap(Entry::getKey, entry -> minMaxComparison(entry.getKey().type(), entry.getValue())));

            Map<Symbol, Object> results = new HashMap<>();
            for (TupleDomain<ColumnHandle> domain : predicates.getPredicates()) {
                if (domain.isNone()) {
                    continue;
                }
                Map<ColumnHandle, NullableValue> entries = TupleDomain.extractFixedValues(domain).orElseThrow();
                for (Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
                    Symbol output = entry.getKey();
                    Symbol input = Symbol.from(getOnlyElement(entry.getValue().getArguments()));
                    NullableValue value = entries.get(columns.get(input));
                    if (value == null) {
                        return Optional.empty();
                    }
                    if (value.isNull()) {
                        continue;
                    }

                    Object current = results.get(output);
                    try {
                        if (current == null || (boolean) comparisons.get(output).invokeExact(value.getValue(), current)) {
                            results.put(output, value.getValue());
                        }
                    }
                    catch (Throwable throwable) {
                        throwIfUnchecked(throwable);
                        throw new RuntimeException(throwable);
                    }
                }
            }

            List<Expression> values = node.getOutputSymbols().stream()
                    .map(output -> (Expression) new Constant(output.type(), results.get(output)))
                    .collect(toImmutableList());
            return Optional.of(new ValuesNode(idAllocator.getNextId(), node.getOutputSymbols(), ImmutableList.of(new Row(values))));
        }

        private Optional<TableScanNode> findTableScan(PlanNode source)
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
