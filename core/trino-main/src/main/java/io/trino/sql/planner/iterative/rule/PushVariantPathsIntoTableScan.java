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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.VariantFieldChain;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.iterative.rule.PushProjectionIntoTableScan.PushedProjections;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.planner.ConnectorExpressionTranslator.translate;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.ReferenceAwareExpressionNodeInliner.replaceExpression;
import static io.trino.sql.planner.VariantFieldChain.matchVariantFieldChain;
import static io.trino.sql.planner.iterative.rule.PushProjectionIntoTableScan.pushProjections;
import static io.trino.sql.planner.plan.Patterns.project;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/// Offers the fields of variant columns that a query uses, such as `v['a']['b']`, to the connector. [PushProjectionIntoTableScan]
/// does this for most projections that are directly over the table scan, but not when a filter is between the two, or when a
/// projection has a lambda or `TRY` that it does not translate.
///
/// The connector may return a variant with only these fields, so a column with any other use, in the projections or in the
/// filter, is offered as a whole. Other expressions are not offered, because the connector could evaluate them for the rows that
/// the filter removes. All expressions stay where they are, so they do not have to be deterministic.
public class PushVariantPathsIntoTableScan
        implements Rule<ProjectNode>
{
    private static final Pattern<ProjectNode> PATTERN = project();

    private final PlannerContext plannerContext;
    private final ScalarStatsCalculator scalarStatsCalculator;

    public PushVariantPathsIntoTableScan(PlannerContext plannerContext, ScalarStatsCalculator scalarStatsCalculator)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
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
        PlanNode source = context.getLookup().resolve(project.getSource());
        // Pushing the use of a row field into the table scan can leave a projection that only drops columns
        if (source instanceof ProjectNode identityProject && identityProject.isIdentity()) {
            source = context.getLookup().resolve(identityProject.getSource());
        }
        Optional<FilterNode> filter = Optional.empty();
        if (source instanceof FilterNode filterNode) {
            filter = Optional.of(filterNode);
            source = context.getLookup().resolve(filterNode.getSource());
        }
        if (!(source instanceof TableScanNode tableScan) || tableScan.getOutputSymbols().stream().noneMatch(symbol -> symbol.type().equals(VARIANT))) {
            return Result.empty();
        }

        // A lambda does not refer to the columns that it captures, but to additional arguments
        Assignments projections = project.getAssignments().rewrite(PushVariantPathsIntoTableScan::inlineCaptures);
        Optional<Expression> predicate = filter.map(FilterNode::getPredicate).map(PushVariantPathsIntoTableScan::inlineCaptures);

        ColumnUses uses = new ColumnUses(new LinkedHashMap<>(), new LinkedHashSet<>());
        projections.expressions().forEach(expression -> collectColumnUses(expression, tableScan, uses));
        predicate.ifPresent(expression -> collectColumnUses(expression, tableScan, uses));
        uses.variantFields().values().removeAll(uses.wholeColumns());
        if (uses.variantFields().isEmpty()) {
            return Result.empty();
        }

        Map<Expression, Symbol> offeredColumns = new LinkedHashMap<>();
        uses.variantFields().forEach((field, column) -> offeredColumns.put(field.getNode(), column));
        uses.wholeColumns().forEach(column -> offeredColumns.put(column.toSymbolReference(), column));
        List<Expression> offered = ImmutableList.copyOf(offeredColumns.keySet());
        List<ConnectorExpression> connectorExpressions = offered.stream()
                .map(expression -> translate(context.getSession(), expression))
                .flatMap(Optional::stream)
                .collect(toImmutableList());
        if (connectorExpressions.size() < offered.size()) {
            return Result.empty();
        }

        Optional<PushedProjections> result = pushProjections(plannerContext, scalarStatsCalculator, tableScan, connectorExpressions, context);
        if (result.isEmpty()) {
            return Result.empty();
        }

        ImmutableMap.Builder<Expression, Expression> newExpressionsBuilder = ImmutableMap.builder();
        for (int i = 0; i < offered.size(); i++) {
            Expression offeredExpression = offered.get(i);
            Expression newExpression = result.get().projections().get(i);
            // The connector can only replace the column. A subscript fails if the variant is not an object, so it must not be
            // evaluated by the connector, which does not know the filter, conditional, or TRY around it.
            Reference column = offeredColumns.get(offeredExpression).toSymbolReference();
            if (!inlineSymbols(_ -> column, newExpression).equals(offeredExpression)) {
                return Result.empty();
            }
            newExpressionsBuilder.put(offeredExpression, newExpression);
        }
        Map<Expression, Expression> newExpressions = newExpressionsBuilder.buildOrThrow();

        Map<NodeRef<Expression>, Expression> newFields = uses.variantFields().keySet().stream()
                .collect(toImmutableMap(identity(), field -> newExpressions.get(field.getNode())));
        Map<Symbol, Expression> newColumns = uses.wholeColumns().stream()
                .collect(toImmutableMap(identity(), column -> newExpressions.get(column.toSymbolReference())));
        UnaryOperator<Expression> rewriter = expression -> LambdaCaptureDesugaringRewriter.rewrite(
                inlineSymbols(
                        symbol -> newColumns.getOrDefault(symbol, symbol.toSymbolReference()),
                        replaceExpression(expression, newFields)),
                context.getSymbolAllocator());

        PlanNode newSource = result.get().tableScan();
        if (filter.isPresent()) {
            newSource = new FilterNode(filter.get().getId(), newSource, rewriter.apply(predicate.orElseThrow()));
        }
        return Result.ofPlanNode(new ProjectNode(project.getId(), newSource, projections.rewrite(rewriter)));
    }

    /// Reverses [LambdaCaptureDesugaringRewriter].
    @VisibleForTesting
    static Expression inlineCaptures(Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
        {
            @Override
            public Expression rewriteBind(Bind node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                // Another rule can replace the captured column by an expression, which must still be evaluated only once
                if (!node.values().stream().allMatch(Reference.class::isInstance)) {
                    return null;
                }
                List<Symbol> arguments = node.function().arguments();
                int captureCount = node.values().size();
                Expression body = inlineSymbols(
                        symbol -> {
                            int argument = arguments.indexOf(symbol);
                            return argument >= 0 && argument < captureCount ? node.values().get(argument) : symbol.toSymbolReference();
                        },
                        node.function().body());
                return new Lambda(arguments.subList(captureCount, arguments.size()), treeRewriter.rewrite(body, context));
            }
        }, expression);
    }

    private static void collectColumnUses(Expression expression, TableScanNode tableScan, ColumnUses uses)
    {
        Optional<Symbol> variantColumn = matchVariantFieldChain(expression)
                .filter(field -> !field.fieldNames().isEmpty())
                .map(VariantFieldChain::column)
                .filter(tableScan.getAssignments()::containsKey);
        if (variantColumn.isPresent()) {
            uses.variantFields().put(NodeRef.of(expression), variantColumn.get());
            return;
        }
        if (expression instanceof Reference reference && tableScan.getAssignments().containsKey(Symbol.from(reference))) {
            uses.wholeColumns().add(Symbol.from(reference));
        }
        expression.children().forEach(child -> collectColumnUses(child, tableScan, uses));
    }

    /// @param variantFields the subscripts of variant columns, each the longest chain with constant names, and their columns
    /// @param wholeColumns the columns with any other use
    private record ColumnUses(Map<NodeRef<Expression>, Symbol> variantFields, Set<Symbol> wholeColumns) {}
}
