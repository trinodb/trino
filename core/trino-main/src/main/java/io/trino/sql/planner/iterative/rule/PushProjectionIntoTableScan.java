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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties.TablePartitioning;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.ConnectorExpressionTranslator;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.matching.Capture.newCapture;
import static io.trino.sql.planner.PartialTranslator.extractPartialTranslations;
import static io.trino.sql.planner.ReferenceAwareExpressionNodeInliner.replaceExpression;
import static io.trino.sql.planner.plan.Patterns.project;
import static io.trino.sql.planner.plan.Patterns.source;
import static io.trino.sql.planner.plan.Patterns.tableScan;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

public class PushProjectionIntoTableScan
        implements Rule<ProjectNode>
{
    private static final Capture<TableScanNode> TABLE_SCAN = newCapture();
    private static final Pattern<ProjectNode> PATTERN = project().with(source().matching(
            tableScan().capturedAs(TABLE_SCAN)));

    private final PlannerContext plannerContext;
    private final ScalarStatsCalculator scalarStatsCalculator;

    public PushProjectionIntoTableScan(PlannerContext plannerContext, ScalarStatsCalculator scalarStatsCalculator)
    {
        this.plannerContext = plannerContext;
        this.scalarStatsCalculator = requireNonNull(scalarStatsCalculator, "scalarStatsCalculator is null");
    }

    @Override
    public Pattern<ProjectNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isAllowPushdownIntoConnectors(session);
    }

    @Override
    public Result apply(ProjectNode project, Captures captures, Context context)
    {
        TableScanNode tableScan = captures.get(TABLE_SCAN);

        Session session = context.getSession();

        // Keep non-determinism on engine side to retain awareness of it.
        // Sometimes table scans are duplicated (e.g. MultipleDistinctAggregationsToSubqueries).
        if (!project.getAssignments().assignments().values().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
            return Result.empty();
        }

        // Extract translatable components from projection expressions. Prepare a mapping from these internal
        // expression nodes to corresponding ConnectorExpression translations.
        Map<NodeRef<Expression>, ConnectorExpression> partialTranslations = project.getAssignments().assignments().entrySet().stream()
                .flatMap(expression ->
                        extractPartialTranslations(
                                expression.getValue(),
                                session).entrySet().stream())
                // Filter out constant expressions. Constant expressions should not be pushed to the connector.
                .filter(entry -> !(entry.getValue() instanceof Constant))
                // Avoid duplicates
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue, (first, _) -> first));

        List<NodeRef<Expression>> nodesForPartialProjections = ImmutableList.copyOf(partialTranslations.keySet());
        List<ConnectorExpression> connectorPartialProjections = ImmutableList.copyOf(partialTranslations.values());

        // The connector would not know about a column that only an untranslatable lambda uses, and could drop it or return only the
        // parts of it that the other projections use
        if (!project.getAssignments().expressions().stream().allMatch(expression -> coversColumnUses(partialTranslations.keySet(), expression, tableScan))) {
            return Result.empty();
        }

        Optional<PushedProjections> result = pushProjections(plannerContext, scalarStatsCalculator, tableScan, connectorPartialProjections, context);
        if (result.isEmpty()) {
            return Result.empty();
        }
        List<Expression> newPartialProjections = result.get().projections();

        // Map internal node references to new partial projections
        ImmutableMap.Builder<NodeRef<Expression>, Expression> nodesToNewPartialProjectionsBuilder = ImmutableMap.builder();
        for (int i = 0; i < nodesForPartialProjections.size(); i++) {
            nodesToNewPartialProjectionsBuilder.put(nodesForPartialProjections.get(i), newPartialProjections.get(i));
        }
        Map<NodeRef<Expression>, Expression> nodesToNewPartialProjections = nodesToNewPartialProjectionsBuilder.buildOrThrow();

        // Stitch partial translations to form new complete projections
        Assignments.Builder newProjectionAssignments = Assignments.builder();
        project.getAssignments().entrySet().forEach(entry -> {
            newProjectionAssignments.put(entry.getKey(), replaceExpression(entry.getValue(), nodesToNewPartialProjections));
        });

        return Result.ofPlanNode(new ProjectNode(context.getIdAllocator().getNextId(), result.get().tableScan(), newProjectionAssignments.build()));
    }

    /**
     * Returns whether every use of a column in the expression is inside one of the translated expressions.
     */
    private static boolean coversColumnUses(Set<NodeRef<Expression>> translated, Expression expression, TableScanNode tableScan)
    {
        if (translated.contains(NodeRef.of(expression))) {
            return true;
        }
        if (expression instanceof Reference reference && tableScan.getAssignments().containsKey(Symbol.from(reference))) {
            return false;
        }
        return expression.children().stream().allMatch(child -> coversColumnUses(translated, child, tableScan));
    }

    /**
     * Offers the projections to the connector.
     *
     * @return the new table scan, and the expressions over its outputs that replace the projections, in the same order.
     *         Empty if the connector does not accept them.
     */
    static Optional<PushedProjections> pushProjections(
            PlannerContext plannerContext,
            ScalarStatsCalculator scalarStatsCalculator,
            TableScanNode tableScan,
            List<ConnectorExpression> connectorPartialProjections,
            Context context)
    {
        Session session = context.getSession();

        Map<String, Symbol> inputVariableMappings = tableScan.getAssignments().keySet().stream()
                .collect(toImmutableMap(Symbol::name, identity()));
        Map<String, ColumnHandle> assignments = inputVariableMappings.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> tableScan.getAssignments().get(entry.getValue())));

        Optional<ProjectionApplicationResult<TableHandle>> result = plannerContext.getMetadata().applyProjection(session, tableScan.getTable(), connectorPartialProjections, assignments);

        if (result.isEmpty()) {
            return Optional.empty();
        }

        List<ConnectorExpression> newConnectorPartialProjections = result.get().getProjections();
        checkState(newConnectorPartialProjections.size() == connectorPartialProjections.size(),
                "Mismatch between input and output projections from the connector: expected %s but got %s",
                connectorPartialProjections.size(),
                newConnectorPartialProjections.size());

        List<Symbol> newScanOutputs = new ArrayList<>();
        Map<Symbol, ColumnHandle> newScanAssignments = new HashMap<>();
        Map<String, Symbol> variableMappings = new HashMap<>();
        for (Assignment assignment : result.get().getAssignments()) {
            Symbol symbol = context.getSymbolAllocator().newSymbol(assignment.getVariable(), assignment.getType());

            newScanOutputs.add(symbol);
            newScanAssignments.put(symbol, assignment.getColumn());
            variableMappings.put(assignment.getVariable(), symbol);
        }

        // Translate partial connector projections back to new partial projections
        List<Expression> newPartialProjections = newConnectorPartialProjections.stream()
                .map(expression -> {
                    Expression translated = ConnectorExpressionTranslator.translate(session, expression, plannerContext, variableMappings, context.getSymbolAllocator());
                    translated = LambdaCaptureDesugaringRewriter.rewrite(translated, context.getSymbolAllocator());
                    // ConnectorExpressionTranslator may or may not preserve optimized form of expressions during round-trip. Avoid potential optimizer loop
                    // by ensuring expression is optimized.
                    return plannerContext.getExpressionOptimizer().process(translated, session, context.getSymbolAllocator(), ImmutableMap.of()).orElse(translated);
                })
                .collect(toImmutableList());

        Optional<PlanNodeStatsEstimate> newStatistics = tableScan.getStatistics().map(statistics -> {
            PlanNodeStatsEstimate.Builder builder = PlanNodeStatsEstimate.builder();
            builder.setOutputRowCount(statistics.getOutputRowCount());

            for (int i = 0; i < connectorPartialProjections.size(); i++) {
                ConnectorExpression inputConnectorExpression = connectorPartialProjections.get(i);
                ConnectorExpression resultConnectorExpression = newConnectorPartialProjections.get(i);
                if (!(resultConnectorExpression instanceof Variable variable)) {
                    continue;
                }
                String resultVariableName = variable.getName();
                Expression inputExpression = ConnectorExpressionTranslator.translate(session, inputConnectorExpression, plannerContext, inputVariableMappings, context.getSymbolAllocator());
                SymbolStatsEstimate symbolStatistics = scalarStatsCalculator.calculate(inputExpression, statistics, session);
                builder.addSymbolStatistics(variableMappings.get(resultVariableName), symbolStatistics);
            }
            return builder.build();
        });

        verifyTablePartitioning(plannerContext, context, tableScan, result.get().getHandle());
        return Optional.of(new PushedProjections(
                new TableScanNode(
                        tableScan.getId(),
                        result.get().getHandle(),
                        newScanOutputs,
                        newScanAssignments,
                        TupleDomain.all(),
                        newStatistics,
                        tableScan.isUpdateTarget(),
                        tableScan.getUseConnectorNodePartitioning()),
                newPartialProjections));
    }

    // PushProjectionIntoTableScan might be executed after AddExchanges and DetermineTableScanNodePartitioning.
    // In that case, table scan node partitioning (if present) was used to fragment plan with ExchangeNodes.
    // Therefore table scan node partitioning should not change after AddExchanges is executed since it would
    // make plan with ExchangeNodes invalid.
    private static void verifyTablePartitioning(
            PlannerContext plannerContext,
            Context context,
            TableScanNode oldTableScan,
            TableHandle newTable)
    {
        if (oldTableScan.getUseConnectorNodePartitioning().isEmpty()) {
            return;
        }

        Optional<TablePartitioning> oldTablePartitioning = plannerContext.getMetadata().getTableProperties(context.getSession(), oldTableScan.getTable()).getTablePartitioning();
        Optional<TablePartitioning> newTablePartitioning = plannerContext.getMetadata().getTableProperties(context.getSession(), newTable).getTablePartitioning();
        verify(newTablePartitioning.equals(oldTablePartitioning), "Partitioning must not change after projection is pushed down");
    }

    record PushedProjections(TableScanNode tableScan, List<Expression> projections)
    {
        PushedProjections
        {
            requireNonNull(tableScan, "tableScan is null");
            projections = ImmutableList.copyOf(projections);
        }
    }
}
