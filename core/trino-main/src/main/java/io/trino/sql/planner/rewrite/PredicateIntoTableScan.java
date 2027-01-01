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

import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.cost.StatsProvider;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties;
import io.trino.metadata.TableProperties.TablePartitioning;
import io.trino.plugin.base.expression.ConnectorExpressions;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Booleans;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.ConnectorExpressionTranslator;
import io.trino.sql.planner.ConnectorExpressionTranslator.ConnectorExpressionTranslation;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.EngineExpressions;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.DynamicFilters.isDynamicFilter;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.rewrite.TableScans.deriveTableStatisticsForPushdown;
import static java.util.Objects.requireNonNull;

/**
 * Lets the connector enforce the predicates on the columns of a table scan.
 */
public final class PredicateIntoTableScan
{
    // Inlining duplicates a projected expression once per reference, so the scratch expression can
    // grow quadratically in the query size; conjuncts that would push it past this many nodes are
    // left out of the derivation.
    private static final long MAX_INLINED_EXPRESSION_SIZE = 10_000;

    private PredicateIntoTableScan() {}

    /**
     * The predicate that the connector also gets as an expression of the engine. The connector can skip data by testing
     * it, even when it does not understand it.
     */
    public enum EnginePredicate
    {
        NONE,
        /**
         * The whole deterministic predicate, unless the domains of the columns express all of it
         */
        DETERMINISTIC,
        /**
         * The part of the deterministic predicate that the domains of the columns do not express. Without such a part,
         * the connector gets nothing at all.
         */
        REMAINING,
    }

    /**
     * Lets the connector enforce as much of a filter as it can, and leaves the rest of the filter above the table scan.
     *
     * @param tableProperties the properties of the table that a handle stands for
     * @param translateConnectorExpression translates an expression that the connector returned. The map has the symbols of its variables
     * @param simplifier simplifies the predicate that is left
     */
    public static Optional<PlanNode> pushFilter(
            FilterNode filterNode,
            TableScanNode node,
            EnginePredicate enginePredicate,
            PlannerContext plannerContext,
            Session session,
            StatsProvider statsProvider,
            Function<TableHandle, TableProperties> tableProperties,
            BiFunction<ConnectorExpression, Map<String, Symbol>, Expression> translateConnectorExpression,
            UnaryOperator<Expression> simplifier)
    {
        SplitExpression splitExpression = splitExpression(filterNode.getPredicate());

        DomainTranslator.ExtractionResult decomposedPredicate = DomainTranslator.getExtractionResult(
                plannerContext,
                session,
                splitExpression.deterministicPredicate());
        boolean domainsAreComplete = Booleans.TRUE.equals(decomposedPredicate.remainingExpression());
        if (enginePredicate == EnginePredicate.REMAINING && domainsAreComplete) {
            return Optional.empty();
        }

        TupleDomain<ColumnHandle> newDomain = decomposedPredicate.tupleDomain()
                .transformKeys(node.getAssignments()::get)
                .intersect(node.getEnforcedConstraint());

        Map<String, ColumnHandle> connectorExpressionAssignments = node.getAssignments()
                .entrySet().stream()
                .collect(toImmutableMap(entry -> entry.getKey().name(), Entry::getValue));
        ConnectorExpressionTranslation expressionTranslation = ConnectorExpressionTranslator.translateConjuncts(
                session,
                decomposedPredicate.remainingExpression(),
                connectorExpressionAssignments.keySet());

        Map<ColumnHandle, Symbol> assignments = ImmutableBiMap.copyOf(node.getAssignments()).inverse();

        ConnectorExpression connectorExpression = expressionTranslation.connectorExpression();

        Constraint constraint;
        // use engine expression only when there is some predicate which could not be translated into tuple domain
        if (enginePredicate != EnginePredicate.NONE && !domainsAreComplete) {
            Expression deterministicPredicate = splitExpression.deterministicPredicate();
            if (enginePredicate == EnginePredicate.REMAINING) {
                deterministicPredicate = decomposedPredicate.remainingExpression();
            }
            // The domain is part of the expression, because connectors also look for the columns in it
            Expression predicate = combineConjuncts(
                    deterministicPredicate,
                    // Simplify the tuple domain to avoid creating an expression with too many nodes,
                    // which would be expensive to serialize into the engine expression below.
                    new DomainTranslator(plannerContext.getMetadata()).toPredicate(getCharVarcharCoercion(session), newDomain.simplify().transformKeys(assignments::get)));
            ConnectorExpression expression = ConnectorExpressions.and(
                    connectorExpression,
                    EngineExpressions.buildEngineExpression(predicate, plannerContext.getExpressionCodec()));
            constraint = new Constraint(newDomain, expression, connectorExpressionAssignments);
        }
        else {
            // Currently, invoking the expression interpreter is very expensive.
            // TODO invoke the interpreter unconditionally when the interpreter becomes cheap enough.
            constraint = new Constraint(newDomain, connectorExpression, connectorExpressionAssignments);
        }

        // check if new domain is wider than domain already provided by table scan
        // TODO do we need to track enforced ConnectorExpression in TableScanNode?
        if (Constant.TRUE.equals(constraint.getExpression()) && newDomain.contains(node.getEnforcedConstraint())) {
            Expression resultingPredicate = simplifier.apply(combineResultingPredicate(
                    splitExpression.dynamicFilter(),
                    Booleans.TRUE,
                    splitExpression.nonDeterministicPredicate(),
                    decomposedPredicate.remainingExpression()));

            if (!Booleans.TRUE.equals(resultingPredicate)) {
                return Optional.of(new FilterNode(filterNode.getId(), node, resultingPredicate));
            }

            return Optional.of(node);
        }

        if (newDomain.isNone()) {
            // TODO: DomainTranslator.fromPredicate can infer that the expression is "false" in some cases (TupleDomain.none()).
            // This should move to another rule that simplifies the filter using that logic and then rely on RemoveTrivialFilters
            // to turn the subtree into a Values node
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }

        Optional<ConstraintApplicationResult<TableHandle>> result = plannerContext.getMetadata().applyFilter(session, node.getTable(), constraint);

        if (result.isEmpty()) {
            return Optional.empty();
        }

        TableHandle newTable = result.get().getHandle();

        TableProperties newTableProperties = tableProperties.apply(newTable);
        if (newTableProperties.getPredicate().isNone()) {
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }

        TupleDomain<ColumnHandle> remainingFilter = result.get().getRemainingFilter();
        Optional<ConnectorExpression> remainingConnectorExpression = result.get().getRemainingExpression();

        verifyTablePartitioning(node, newTableProperties, tableProperties);

        TableScanNode tableScan = new TableScanNode(
                node.getId(),
                newTable,
                node.getOutputSymbols(),
                node.getAssignments(),
                computeEnforced(newDomain, remainingFilter),
                // TODO (https://github.com/trinodb/trino/issues/8144) distinguish between predicate pushed down and remaining
                deriveTableStatisticsForPushdown(statsProvider, session, result.get().isPrecalculateStatistics(), filterNode),
                node.isUpdateTarget(),
                node.getUseConnectorNodePartitioning());

        Expression remainingDecomposedPredicate;
        if (remainingConnectorExpression.isEmpty() || remainingConnectorExpression.get().equals(constraint.getExpression())) {
            remainingDecomposedPredicate = decomposedPredicate.remainingExpression();
        }
        else {
            Map<String, Symbol> variableMappings = assignments.values().stream()
                    .collect(toImmutableMap(Symbol::name, Function.identity()));
            // translate inlines the IR predicate wrapped by any $engine_expression the connector
            // echoed back, regardless of where it appears in the expression tree
            Expression translatedExpression = translateConnectorExpression.apply(remainingConnectorExpression.get(), variableMappings);
            remainingDecomposedPredicate = combineConjuncts(translatedExpression, expressionTranslation.remainingExpression());
        }

        Expression resultingPredicate = simplifier.apply(combineResultingPredicate(
                splitExpression.dynamicFilter(),
                new DomainTranslator(plannerContext.getMetadata()).toPredicate(getCharVarcharCoercion(session), remainingFilter.transformKeys(assignments::get)),
                splitExpression.nonDeterministicPredicate(),
                remainingDecomposedPredicate));

        if (!Booleans.TRUE.equals(resultingPredicate)) {
            return Optional.of(new FilterNode(filterNode.getId(), tableScan, resultingPredicate));
        }

        return Optional.of(tableScan);
    }

    // A predicate might be pushed after AddExchanges and DetermineTableScanNodePartitioning.
    // In that case, table scan node partitioning (if present) was used to fragment plan with ExchangeNodes.
    // Therefore table scan node partitioning should not change after AddExchanges is executed since it would
    // make plan with ExchangeNodes invalid.
    private static void verifyTablePartitioning(TableScanNode oldTableScan, TableProperties newTableProperties, Function<TableHandle, TableProperties> tableProperties)
    {
        if (oldTableScan.getUseConnectorNodePartitioning().isEmpty()) {
            return;
        }

        Optional<TablePartitioning> oldTablePartitioning = tableProperties.apply(oldTableScan.getTable()).getTablePartitioning();
        verify(newTableProperties.getTablePartitioning().equals(oldTablePartitioning), "Partitioning must not change after predicate is pushed down");
    }

    private static SplitExpression splitExpression(Expression predicate)
    {
        List<Expression> dynamicFilters = new ArrayList<>();
        List<Expression> deterministicPredicates = new ArrayList<>();
        List<Expression> nonDeterministicPredicate = new ArrayList<>();

        for (Expression conjunct : extractConjuncts(predicate)) {
            if (isDynamicFilter(conjunct)) {
                // dynamic filters have no meaning for connectors, so don't pass them
                dynamicFilters.add(conjunct);
            }
            else if (isDeterministic(conjunct)) {
                deterministicPredicates.add(conjunct);
            }
            else {
                // don't include non-deterministic predicates
                nonDeterministicPredicate.add(conjunct);
            }
        }

        return new SplitExpression(
                combineConjuncts(dynamicFilters),
                combineConjuncts(deterministicPredicates),
                combineConjuncts(nonDeterministicPredicate));
    }

    public static Expression combineResultingPredicate(
            Expression dynamicFilter,
            Expression unenforcedConstraints,
            Expression nonDeterministicPredicate,
            Expression remainingDecomposedPredicate)
    {
        // The order of the arguments to combineConjuncts matters:
        // * Dynamic filters go first because they cannot fail,
        // * Unenforced constraints go next because they can only be simple column references,
        //   which are not prone to logic errors such as out-of-bound access, div-by-zero, etc.
        // * Conjuncts in non-deterministic expressions and non-TupleDomain-expressible expressions should
        //   retain their original (maybe intermixed) order from the input predicate. However, this is not implemented yet.
        // * Short of implementing the previous bullet point, the current order of non-deterministic expressions
        //   and non-TupleDomain-expressible expressions should be retained. Changing the order can lead
        //   to failures of previously successful queries.
        return combineConjuncts(dynamicFilter, unenforcedConstraints, nonDeterministicPredicate, remainingDecomposedPredicate);
    }

    private static TupleDomain<ColumnHandle> computeEnforced(TupleDomain<ColumnHandle> predicate, TupleDomain<ColumnHandle> unenforced)
    {
        // The engine requested the connector to apply a filter with a non-none TupleDomain.
        // A TupleDomain is effectively a list of column-Domain pairs.
        // The connector is expected enforce the respective domain entirely on none, some, or all of the columns.
        // 1. When the connector could enforce none of the domains, the unenforced would be equal to predicate;
        // 2. When the connector could enforce some of the domains, the unenforced would contain a subset of the column-Domain pairs;
        // 3. When the connector could enforce all of the domains, the unenforced would be TupleDomain.all().

        // In all 3 cases shown above, the unenforced is not TupleDomain.none().
        checkArgument(!unenforced.isNone(), "Unexpected unenforced none tuple domain");

        Map<ColumnHandle, Domain> predicateDomains = predicate.getDomains().get();
        Map<ColumnHandle, Domain> unenforcedDomains = unenforced.getDomains().get();
        ImmutableMap.Builder<ColumnHandle, Domain> enforcedDomainsBuilder = ImmutableMap.builder();
        for (Entry<ColumnHandle, Domain> entry : predicateDomains.entrySet()) {
            ColumnHandle predicateColumnHandle = entry.getKey();
            Domain predicateDomain = entry.getValue();
            if (unenforcedDomains.containsKey(predicateColumnHandle)) {
                Domain unenforcedDomain = unenforcedDomains.get(predicateColumnHandle);
                checkArgument(
                        predicateDomain.contains(unenforcedDomain),
                        "Unexpected unenforced domain %s on column %s. Expected all, none, or a domain equal to or narrower than %s",
                        unenforcedDomain,
                        predicateColumnHandle,
                        predicateDomain);
            }
            else {
                enforcedDomainsBuilder.put(predicateColumnHandle, predicateDomain);
            }
        }
        return TupleDomain.withColumnDomains(enforcedDomainsBuilder.buildOrThrow());
    }

    private record SplitExpression(Expression dynamicFilter, Expression deterministicPredicate, Expression nonDeterministicPredicate)
    {
        private SplitExpression
        {
            requireNonNull(dynamicFilter, "dynamicFilter is null");
            requireNonNull(deterministicPredicate, "deterministicPredicate is null");
            requireNonNull(nonDeterministicPredicate, "nonDeterministicPredicate is null");
        }
    }

    /**
     * Derives a constraint for the connector from a filter above a projection, without moving the filter.
     * <p>
     * A conjunct that uses a projected expression more than once stays above the projection, because the expression would
     * be computed more than once below it. Here the expressions are inlined only to find out which values of the columns
     * can match. The inlined predicate is not part of the plan.
     *
     * @param isInliningCandidate whether a conjunct can be moved below the projection. Such conjuncts are left alone.
     * @param tableProperties the properties of the table that a handle stands for
     */
    public static Optional<PlanNode> deriveConstraint(
            FilterNode filterNode,
            UnaryOperator<PlanNode> resolver,
            BiPredicate<Expression, ProjectNode> isInliningCandidate,
            PlannerContext plannerContext,
            Session session,
            StatsProvider statsProvider,
            Function<TableHandle, TableProperties> tableProperties)
    {
        if (!(resolver.apply(filterNode.getSource()) instanceof ProjectNode project)) {
            return Optional.empty();
        }
        // The constraint is valid regardless of the rows that a filter below the projection removes
        Optional<FilterNode> residualFilter = Optional.empty();
        PlanNode source = resolver.apply(project.getSource());
        if (source instanceof FilterNode residual) {
            residualFilter = Optional.of(residual);
            source = resolver.apply(residual.getSource());
        }
        if (!(source instanceof TableScanNode tableScan)) {
            return Optional.empty();
        }

        // Substituting an assignment into the predicate is semantics-preserving only for
        // deterministic assignments; conjuncts must also be deterministic and dynamic filters
        // are meaningless to connectors.
        List<Expression> candidateConjuncts = extractConjuncts(filterNode.getPredicate()).stream()
                .filter(conjunct -> !isDynamicFilter(conjunct) && isDeterministic(conjunct))
                // Inlinable conjuncts are left to the predicate pushdown and pushFilter,
                // which enforce them in the connector and remove them from the filter; enforcing the
                // domain here first would leave the conjunct in the filter permanently.
                .filter(conjunct -> !isInliningCandidate.test(conjunct, project))
                .filter(conjunct -> SymbolsExtractor.extractUnique(conjunct).stream()
                        .allMatch(symbol -> {
                            Expression assignment = project.getAssignments().get(symbol);
                            return assignment != null && isDeterministic(assignment);
                        }))
                .collect(toImmutableList());
        if (candidateConjuncts.isEmpty()) {
            return Optional.empty();
        }

        // Count each conjunct's inlined size without building it, and leave out the conjuncts
        // that do not fit the remaining budget: every candidate conjunct is a necessary condition on
        // its own, so a domain derived from the ones that fit is still a valid superset. Assignment
        // sizes are cached per symbol.
        Map<Symbol, Long> assignmentSizes = new HashMap<>();
        long remainingBudget = MAX_INLINED_EXPRESSION_SIZE;
        ImmutableList.Builder<Expression> conjunctsWithinBudget = ImmutableList.builder();
        for (Expression conjunct : candidateConjuncts) {
            long inlinedSize = preOrder(conjunct).count();
            for (Symbol symbol : SymbolsExtractor.extractAll(conjunct)) {
                inlinedSize += assignmentSizes.computeIfAbsent(symbol, key -> preOrder(project.getAssignments().get(key)).count());
            }
            if (inlinedSize <= remainingBudget) {
                remainingBudget -= inlinedSize;
                conjunctsWithinBudget.add(conjunct);
            }
        }
        List<Expression> conjuncts = conjunctsWithinBudget.build();
        if (conjuncts.isEmpty()) {
            return Optional.empty();
        }

        Expression inlined = inlineSymbols(project.getAssignments()::get, combineConjuncts(conjuncts));

        DomainTranslator.ExtractionResult decomposedPredicate = DomainTranslator.getExtractionResult(plannerContext, session, inlined);

        TupleDomain<ColumnHandle> domain = decomposedPredicate.tupleDomain()
                .transformKeys(tableScan.getAssignments()::get);
        Optional<PlanNode> narrowedScan = narrowScan(tableScan, domain, plannerContext, session, statsProvider, tableProperties);
        if (narrowedScan.isEmpty()) {
            return Optional.empty();
        }
        if (narrowedScan.get() instanceof ValuesNode) {
            // the inlined predicate is equivalent to the original filter over the projection,
            // so an unsatisfiable domain means the filter matches no rows
            return Optional.of(new ValuesNode(filterNode.getId(), filterNode.getOutputSymbols()));
        }

        PlanNode newSource = narrowedScan.get();
        if (residualFilter.isPresent()) {
            newSource = residualFilter.get().replaceChildren(ImmutableList.of(newSource));
        }
        PlanNode newProject = project.replaceChildren(ImmutableList.of(newSource));
        return Optional.of(filterNode.replaceChildren(ImmutableList.of(newProject)));
    }

    /**
     * Lets the connector skip rows that a filter above the table scan removes. The filter has to stay in the plan, because the
     * connector may not enforce the domain.
     *
     * @param domain values of the columns that all rows that pass the filter have
     * @param tableProperties the properties of the table that a handle stands for
     * @return the new table scan, or a {@link ValuesNode} without rows if no row can pass the filter, or empty if the connector does not skip more rows
     */
    public static Optional<PlanNode> narrowScan(
            TableScanNode tableScan,
            TupleDomain<ColumnHandle> domain,
            PlannerContext plannerContext,
            Session session,
            StatsProvider statsProvider,
            Function<TableHandle, TableProperties> tableProperties)
    {
        TupleDomain<ColumnHandle> newDomain = domain.intersect(tableScan.getEnforcedConstraint());

        if (newDomain.contains(tableScan.getEnforcedConstraint())) {
            // no narrowing over what the scan already enforces
            return Optional.empty();
        }

        if (newDomain.isNone()) {
            return Optional.of(new ValuesNode(tableScan.getId(), tableScan.getOutputSymbols()));
        }

        Optional<ConstraintApplicationResult<TableHandle>> result =
                plannerContext.getMetadata().applyFilter(session, tableScan.getTable(), new Constraint(newDomain));
        if (result.isEmpty()) {
            return Optional.empty();
        }

        TableHandle newTable = result.get().getHandle();
        TableProperties newTableProperties = tableProperties.apply(newTable);
        if (newTableProperties.getPredicate().isNone()) {
            return Optional.of(new ValuesNode(tableScan.getId(), tableScan.getOutputSymbols()));
        }

        TupleDomain<ColumnHandle> newEnforcedConstraint = computeEnforced(newDomain, result.get().getRemainingFilter());
        if (newTable.equals(tableScan.getTable()) && newEnforcedConstraint.equals(tableScan.getEnforcedConstraint())) {
            return Optional.empty();
        }

        verifyTablePartitioning(tableScan, newTableProperties, tableProperties);

        return Optional.of(new TableScanNode(
                tableScan.getId(),
                newTable,
                tableScan.getOutputSymbols(),
                tableScan.getAssignments(),
                newEnforcedConstraint,
                // The scan's statistics (if any) still describe a superset of the narrowed scan and
                // may be unreproducible by the connector, so they are inherited rather than dropped.
                // Otherwise the pre-narrowing scan estimate is frozen regardless of whether the
                // connector asks for it: the filter stays in the plan and estimates the complete
                // predicate on top of the scan, so statistics the connector computes for the narrowed
                // handle would count the derived domain's selectivity a second time. Unlike
                // in pushFilter, the estimate is taken from the scan rather than the filter
                // for the same reason.
                tableScan.getStatistics().or(() -> deriveTableStatisticsForPushdown(statsProvider, session, true, tableScan)),
                tableScan.isUpdateTarget(),
                tableScan.getUseConnectorNodePartitioning()));
    }
}
