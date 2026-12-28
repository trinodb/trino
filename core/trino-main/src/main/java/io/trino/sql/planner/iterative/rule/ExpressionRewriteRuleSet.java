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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PatternRecognitionNode.Measure;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.rowpattern.AggregationValuePointer;
import io.trino.sql.planner.rowpattern.ClassifierValuePointer;
import io.trino.sql.planner.rowpattern.ExpressionAndValuePointers;
import io.trino.sql.planner.rowpattern.MatchNumberValuePointer;
import io.trino.sql.planner.rowpattern.ScalarValuePointer;
import io.trino.sql.planner.rowpattern.ValuePointer;
import io.trino.sql.planner.rowpattern.ir.IrLabel;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static io.trino.sql.planner.plan.Patterns.aggregation;
import static io.trino.sql.planner.plan.Patterns.filter;
import static io.trino.sql.planner.plan.Patterns.join;
import static io.trino.sql.planner.plan.Patterns.patternRecognition;
import static io.trino.sql.planner.plan.Patterns.project;
import static io.trino.sql.planner.plan.Patterns.values;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class ExpressionRewriteRuleSet
{
    public interface ExpressionRewriter
    {
        Expression rewrite(Expression expression, Rule.Context context);

        default boolean rewritesConstants()
        {
            return true;
        }

        static ExpressionRewriter skipConstants(ExpressionRewriter rewriter)
        {
            requireNonNull(rewriter, "rewriter is null");
            if (!rewriter.rewritesConstants()) {
                return rewriter;
            }
            return new ExpressionRewriter()
            {
                @Override
                public Expression rewrite(Expression expression, Rule.Context context)
                {
                    if (expression instanceof Constant) {
                        return expression;
                    }
                    return rewriter.rewrite(expression, context);
                }

                @Override
                public boolean rewritesConstants()
                {
                    return false;
                }

                @Override
                public String toString()
                {
                    return rewriter.toString();
                }
            };
        }
    }

    private final ExpressionRewriter rewriter;
    private final Predicate<Session> enabled;

    public ExpressionRewriteRuleSet(ExpressionRewriter rewriter)
    {
        this(rewriter, _ -> true);
    }

    public ExpressionRewriteRuleSet(ExpressionRewriter rewriter, Predicate<Session> enabled)
    {
        this.rewriter = requireNonNull(rewriter, "rewriter is null");
        this.enabled = requireNonNull(enabled, "enabled is null");
    }

    public Set<Rule<?>> rules()
    {
        return ImmutableSet.of(
                projectExpressionRewrite(),
                aggregationExpressionRewrite(),
                filterExpressionRewrite(),
                joinExpressionRewrite(),
                valuesExpressionRewrite(),
                patternRecognitionExpressionRewrite());
    }

    public Rule<?> projectExpressionRewrite()
    {
        return new ProjectExpressionRewrite(rewriter, enabled);
    }

    public Rule<?> aggregationExpressionRewrite()
    {
        return new AggregationExpressionRewrite(rewriter, enabled);
    }

    public Rule<?> filterExpressionRewrite()
    {
        return new FilterExpressionRewrite(rewriter, enabled);
    }

    public Rule<?> joinExpressionRewrite()
    {
        return new JoinExpressionRewrite(rewriter, enabled);
    }

    public Rule<?> valuesExpressionRewrite()
    {
        return new ValuesExpressionRewrite(rewriter, enabled);
    }

    public Rule<?> patternRecognitionExpressionRewrite()
    {
        return new PatternRecognitionExpressionRewrite(rewriter, enabled);
    }

    private static final class ProjectExpressionRewrite
            implements Rule<ProjectNode>
    {
        private final ExpressionRewriter rewriter;
        private final Predicate<Session> enabled;

        ProjectExpressionRewrite(ExpressionRewriter rewriter, Predicate<Session> enabled)
        {
            this.rewriter = rewriter;
            this.enabled = enabled;
        }

        @Override
        public boolean isEnabled(Session session)
        {
            return enabled.test(session);
        }

        @Override
        public Pattern<ProjectNode> getPattern()
        {
            return project();
        }

        @Override
        public Result apply(ProjectNode projectNode, Captures captures, Context context)
        {
            Assignments assignments = projectNode.getAssignments();
            ImmutableMap.Builder<Symbol, Expression> rewrittenAssignments = null;
            int index = 0;
            for (Entry<Symbol, Expression> entry : assignments.entrySet()) {
                Expression original = entry.getValue();
                Expression rewritten = rewriter.rewrite(original, context);
                if (rewritten != original && !original.equals(rewritten)) {
                    if (rewrittenAssignments == null) {
                        rewrittenAssignments = ImmutableMap.builderWithExpectedSize(assignments.size());
                        int copied = 0;
                        for (Entry<Symbol, Expression> previous : assignments.entrySet()) {
                            if (copied == index) {
                                break;
                            }
                            rewrittenAssignments.put(previous);
                            copied++;
                        }
                    }
                    rewrittenAssignments.put(entry.getKey(), rewritten);
                }
                else if (rewrittenAssignments != null) {
                    rewrittenAssignments.put(entry);
                }
                index++;
            }
            if (rewrittenAssignments != null) {
                return Result.ofPlanNode(new ProjectNode(projectNode.getId(), projectNode.getSource(), new Assignments(rewrittenAssignments.buildOrThrow())));
            }
            return Result.empty();
        }

        @Override
        public String toString()
        {
            return format("%s(%s)", getClass().getSimpleName(), rewriter);
        }
    }

    private static final class AggregationExpressionRewrite
            implements Rule<AggregationNode>
    {
        private final ExpressionRewriter rewriter;
        private final Predicate<Session> enabled;

        AggregationExpressionRewrite(ExpressionRewriter rewriter, Predicate<Session> enabled)
        {
            this.rewriter = rewriter;
            this.enabled = enabled;
        }

        @Override
        public boolean isEnabled(Session session)
        {
            return enabled.test(session);
        }

        @Override
        public Pattern<AggregationNode> getPattern()
        {
            return aggregation();
        }

        @Override
        public Result apply(AggregationNode aggregationNode, Captures captures, Context context)
        {
            Map<Symbol, Aggregation> originalAggregations = aggregationNode.getAggregations();
            ImmutableMap.Builder<Symbol, Aggregation> aggregations = null;
            int index = 0;
            for (Entry<Symbol, Aggregation> entry : originalAggregations.entrySet()) {
                Aggregation aggregation = entry.getValue();
                List<Expression> originalArguments = aggregation.getArguments();
                ImmutableList.Builder<Expression> rewrittenArguments = null;
                for (int i = 0; i < originalArguments.size(); i++) {
                    Expression argument = originalArguments.get(i);
                    Expression rewrittenArgument = rewriter.rewrite(argument, context);
                    if (rewrittenArgument != argument && !argument.equals(rewrittenArgument)) {
                        if (rewrittenArguments == null) {
                            rewrittenArguments = ImmutableList.builderWithExpectedSize(originalArguments.size());
                            for (int j = 0; j < i; j++) {
                                rewrittenArguments.add(originalArguments.get(j));
                            }
                        }
                        rewrittenArguments.add(rewrittenArgument);
                    }
                    else if (rewrittenArguments != null) {
                        rewrittenArguments.add(argument);
                    }
                }
                if (rewrittenArguments != null) {
                    if (aggregations == null) {
                        aggregations = ImmutableMap.builderWithExpectedSize(originalAggregations.size());
                        int copied = 0;
                        for (Entry<Symbol, Aggregation> previous : originalAggregations.entrySet()) {
                            if (copied == index) {
                                break;
                            }
                            aggregations.put(previous);
                            copied++;
                        }
                    }
                    aggregations.put(entry.getKey(), new Aggregation(
                            aggregation.getResolvedFunction(),
                            rewrittenArguments.build(),
                            aggregation.isDistinct(),
                            aggregation.getFilter(),
                            aggregation.getOrderingScheme(),
                            aggregation.getMask()));
                }
                else if (aggregations != null) {
                    aggregations.put(entry);
                }
                index++;
            }
            if (aggregations != null) {
                return Result.ofPlanNode(AggregationNode.builderFrom(aggregationNode)
                        .setAggregations(aggregations.buildOrThrow())
                        .build());
            }
            return Result.empty();
        }

        @Override
        public String toString()
        {
            return format("%s(%s)", getClass().getSimpleName(), rewriter);
        }
    }

    private static final class FilterExpressionRewrite
            implements Rule<FilterNode>
    {
        private final ExpressionRewriter rewriter;
        private final Predicate<Session> enabled;

        FilterExpressionRewrite(ExpressionRewriter rewriter, Predicate<Session> enabled)
        {
            this.rewriter = rewriter;
            this.enabled = enabled;
        }

        @Override
        public boolean isEnabled(Session session)
        {
            return enabled.test(session);
        }

        @Override
        public Pattern<FilterNode> getPattern()
        {
            return filter();
        }

        @Override
        public Result apply(FilterNode filterNode, Captures captures, Context context)
        {
            Expression original = filterNode.getPredicate();
            Expression rewritten = rewriter.rewrite(original, context);
            if (rewritten == original || original.equals(rewritten)) {
                return Result.empty();
            }
            return Result.ofPlanNode(new FilterNode(filterNode.getId(), filterNode.getSource(), rewritten));
        }

        @Override
        public String toString()
        {
            return format("%s(%s)", getClass().getSimpleName(), rewriter);
        }
    }

    private static final class JoinExpressionRewrite
            implements Rule<JoinNode>
    {
        private final ExpressionRewriter rewriter;
        private final Predicate<Session> enabled;

        JoinExpressionRewrite(ExpressionRewriter rewriter, Predicate<Session> enabled)
        {
            this.rewriter = rewriter;
            this.enabled = enabled;
        }

        @Override
        public boolean isEnabled(Session session)
        {
            return enabled.test(session);
        }

        @Override
        public Pattern<JoinNode> getPattern()
        {
            return join();
        }

        @Override
        public Result apply(JoinNode joinNode, Captures captures, Context context)
        {
            if (joinNode.getFilter().isEmpty()) {
                return Result.empty();
            }
            Expression original = joinNode.getFilter().get();
            Expression rewritten = rewriter.rewrite(original, context);
            if (rewritten == original || original.equals(rewritten)) {
                return Result.empty();
            }
            return Result.ofPlanNode(new JoinNode(
                    joinNode.getId(),
                    joinNode.getType(),
                    joinNode.getLeft(),
                    joinNode.getRight(),
                    joinNode.getCriteria(),
                    joinNode.getLeftOutputSymbols(),
                    joinNode.getRightOutputSymbols(),
                    joinNode.isMaySkipOutputDuplicates(),
                    Optional.of(rewritten),
                    joinNode.getDistributionType(),
                    joinNode.isSpillable(),
                    joinNode.getDynamicFilters(),
                    joinNode.getReorderJoinStatsAndCost()));
        }

        @Override
        public String toString()
        {
            return format("%s(%s)", getClass().getSimpleName(), rewriter);
        }
    }

    private static final class ValuesExpressionRewrite
            implements Rule<ValuesNode>
    {
        private final ExpressionRewriter rewriter;
        private final Predicate<Session> enabled;

        ValuesExpressionRewrite(ExpressionRewriter rewriter, Predicate<Session> enabled)
        {
            this.rewriter = rewriter;
            this.enabled = enabled;
        }

        @Override
        public boolean isEnabled(Session session)
        {
            return enabled.test(session);
        }

        @Override
        public Pattern<ValuesNode> getPattern()
        {
            return values();
        }

        @Override
        public Result apply(ValuesNode valuesNode, Captures captures, Context context)
        {
            if (valuesNode.getRows().isEmpty()) {
                return Result.empty();
            }

            if (!rewriter.rewritesConstants() && valuesNode.isAllConstantRows()) {
                return Result.empty();
            }

            List<Expression> originalRows = valuesNode.getRows().get();
            ImmutableList.Builder<Expression> rows = null;
            for (int rowIndex = 0; rowIndex < originalRows.size(); rowIndex++) {
                Expression original = originalRows.get(rowIndex);
                Expression rewritten;
                if (original instanceof Row row) {
                    // preserve the structure of row
                    rewritten = rewriteRow(row, context);
                }
                else {
                    rewritten = rewriter.rewrite(original, context);
                }
                if (rewritten != original && !original.equals(rewritten)) {
                    if (rows == null) {
                        rows = ImmutableList.builderWithExpectedSize(originalRows.size());
                        for (int j = 0; j < rowIndex; j++) {
                            rows.add(originalRows.get(j));
                        }
                    }
                    rows.add(rewritten);
                }
                else if (rows != null) {
                    rows.add(original);
                }
            }
            if (rows != null) {
                return Result.ofPlanNode(new ValuesNode(valuesNode.getId(), valuesNode.getOutputSymbols(), rows.build()));
            }
            return Result.empty();
        }

        private Row rewriteRow(Row row, Context context)
        {
            List<Expression> items = row.items();
            ImmutableList.Builder<Expression> rewrittenItems = null;
            for (int i = 0; i < items.size(); i++) {
                Expression item = items.get(i);
                Expression rewrittenItem = rewriter.rewrite(item, context);
                if (rewrittenItem != item && !item.equals(rewrittenItem)) {
                    if (rewrittenItems == null) {
                        rewrittenItems = ImmutableList.builderWithExpectedSize(items.size());
                        for (int j = 0; j < i; j++) {
                            rewrittenItems.add(items.get(j));
                        }
                    }
                    rewrittenItems.add(rewrittenItem);
                }
                else if (rewrittenItems != null) {
                    rewrittenItems.add(item);
                }
            }
            if (rewrittenItems != null) {
                return new Row(rewrittenItems.build(), row.type());
            }
            return row;
        }

        @Override
        public String toString()
        {
            return format("%s(%s)", getClass().getSimpleName(), rewriter);
        }
    }

    private static final class PatternRecognitionExpressionRewrite
            implements Rule<PatternRecognitionNode>
    {
        private final ExpressionRewriter rewriter;
        private final Predicate<Session> enabled;

        PatternRecognitionExpressionRewrite(ExpressionRewriter rewriter, Predicate<Session> enabled)
        {
            this.rewriter = rewriter;
            this.enabled = enabled;
        }

        @Override
        public boolean isEnabled(Session session)
        {
            return enabled.test(session);
        }

        @Override
        public Pattern<PatternRecognitionNode> getPattern()
        {
            return patternRecognition();
        }

        @Override
        public Result apply(PatternRecognitionNode node, Captures captures, Context context)
        {
            boolean anyRewritten = false;

            // rewrite MEASURES expressions
            ImmutableMap.Builder<Symbol, Measure> rewrittenMeasures = ImmutableMap.builder();
            for (Entry<Symbol, Measure> entry : node.getMeasures().entrySet()) {
                ExpressionAndValuePointers pointers = entry.getValue().getExpressionAndValuePointers();
                Optional<ExpressionAndValuePointers> newPointers = rewrite(pointers, context);
                if (newPointers.isPresent()) {
                    anyRewritten = true;
                    rewrittenMeasures.put(entry.getKey(), new Measure(newPointers.get(), entry.getValue().getType()));
                }
                else {
                    rewrittenMeasures.put(entry);
                }
            }

            // rewrite DEFINE expressions
            ImmutableMap.Builder<IrLabel, ExpressionAndValuePointers> rewrittenDefinitions = ImmutableMap.builder();
            for (Entry<IrLabel, ExpressionAndValuePointers> entry : node.getVariableDefinitions().entrySet()) {
                ExpressionAndValuePointers pointers = entry.getValue();
                Optional<ExpressionAndValuePointers> newPointers = rewrite(pointers, context);
                if (newPointers.isPresent()) {
                    anyRewritten = true;
                    rewrittenDefinitions.put(entry.getKey(), newPointers.get());
                }
                else {
                    rewrittenDefinitions.put(entry);
                }
            }

            if (anyRewritten) {
                return Result.ofPlanNode(new PatternRecognitionNode(
                        node.getId(),
                        node.getSource(),
                        node.getSpecification(),
                        node.getPrePartitionedInputs(),
                        node.getPreSortedOrderPrefix(),
                        node.getWindowFunctions(),
                        rewrittenMeasures.buildOrThrow(),
                        node.getCommonBaseFrame(),
                        node.getRowsPerMatch(),
                        node.getSkipToLabels(),
                        node.getSkipToPosition(),
                        node.isInitial(),
                        node.getPattern(),
                        rewrittenDefinitions.buildOrThrow()));
            }

            return Result.empty();
        }

        // return Optional containing the rewritten ExpressionAndValuePointers, or Optional.empty() in case when no rewrite applies
        private Optional<ExpressionAndValuePointers> rewrite(ExpressionAndValuePointers pointers, Context context)
        {
            boolean rewritten = false;

            // rewrite top-level expression
            Expression newExpression = rewriter.rewrite(pointers.getExpression(), context);
            if (!pointers.getExpression().equals(newExpression)) {
                rewritten = true;
            }

            // prune unused symbols
            ImmutableList.Builder<ExpressionAndValuePointers.Assignment> newAssignments = ImmutableList.builder();

            Set<Symbol> newSymbols = SymbolsExtractor.extractUnique(newExpression);
            for (ExpressionAndValuePointers.Assignment assignment : pointers.getAssignments()) {
                if (newSymbols.contains(assignment.symbol())) {
                    ValuePointer newPointer = switch (assignment.valuePointer()) {
                        case ClassifierValuePointer pointer -> pointer;
                        case MatchNumberValuePointer pointer -> pointer;
                        case ScalarValuePointer pointer -> pointer;
                        case AggregationValuePointer pointer -> {
                            ImmutableList.Builder<Expression> newArguments = ImmutableList.builder();
                            for (Expression argument : pointer.getArguments()) {
                                Expression newArgument = rewriter.rewrite(argument, context);
                                if (!newArgument.equals(argument)) {
                                    rewritten = true;
                                }
                                newArguments.add(newArgument);
                            }
                            yield new AggregationValuePointer(
                                    pointer.getFunction(),
                                    pointer.getSetDescriptor(),
                                    newArguments.build(),
                                    pointer.getClassifierSymbol(),
                                    pointer.getMatchNumberSymbol());
                        }
                    };

                    newAssignments.add(new ExpressionAndValuePointers.Assignment(assignment.symbol(), newPointer));
                }
            }

            if (rewritten) {
                return Optional.of(new ExpressionAndValuePointers(newExpression, newAssignments.build()));
            }

            return Optional.empty();
        }

        @Override
        public String toString()
        {
            return format("%s(%s)", getClass().getSimpleName(), rewriter);
        }
    }
}
