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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.EffectivePredicateExtractor;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rewrite.AggregationFilterPushdown;
import io.trino.sql.planner.rewrite.AggregationOverOuterJoin;
import io.trino.sql.planner.rewrite.FilterRewrites;
import io.trino.sql.planner.rewrite.JoinPredicateSplitter;
import io.trino.sql.planner.rewrite.JoinPredicateSplitter.JoinPredicates;
import io.trino.sql.planner.rewrite.PredicateSplitter;
import io.trino.sql.planner.rewrite.PredicateSplitter.SplitPredicate;
import io.trino.sql.planner.rewrite.UnusedOuterJoinRows;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.isPushAggregationThroughOuterJoin;
import static io.trino.SystemSessionProperties.isRewriteFilteringSemiJoinToInnerJoin;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.filterConjuncts;
import static io.trino.sql.ir.IrUtils.filterDeterministicConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.SampleNode.Type.BERNOULLI;
import static io.trino.sql.planner.rewrite.JoinPredicateSplitter.comparesJoinSides;
import static io.trino.sql.planner.v2.analysis.LeakproofExpressions.isLeakproof;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.anyValue;
import static io.trino.util.MoreLists.filteredCopy;
import static java.util.Objects.requireNonNull;

/**
 * Moves every predicate as close to the tables as it can get, in one walk from the root to the leaves.
 * <p>
 * The walk carries the predicate that the rows of the current node have to pass. A join also moves predicates from one of
 * its inputs to the other, through the equalities between them. Everything that the walk builds is simplified on the way
 * back up, so the plan needs no cleanup afterwards.
 */
final class PredicatePlacement
{
    private final NormalizationContext context;
    private final PlanSimplifier simplifier;
    private final PlannerContext plannerContext;
    private final Session session;
    private final Function<PlanNode, Expression> effectivePredicate;
    private final PredicateSplitter splitter;
    private final JoinPredicateSplitter joinSplitter;
    private final UnusedOuterJoinRows unusedOuterJoinRows;
    private final JoinSidePredicates sidePredicates;

    private PredicatePlacement(NormalizationContext context, PlanSimplifier simplifier, boolean useTableProperties)
    {
        this.context = requireNonNull(context, "context is null");
        this.simplifier = requireNonNull(simplifier, "simplifier is null");
        this.plannerContext = context.plannerContext();
        this.session = context.session();
        this.effectivePredicate = new EffectivePredicateExtractor(plannerContext, useTableProperties)
                .memoizing(session, context.symbolAllocator());
        this.splitter = new PredicateSplitter(plannerContext, session);
        this.joinSplitter = new JoinPredicateSplitter(plannerContext, session);
        this.unusedOuterJoinRows = new UnusedOuterJoinRows(plannerContext, session, context.symbolAllocator());
        this.sidePredicates = new JoinSidePredicates(context, joinSplitter);
    }

    static PlanNode placePredicates(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        return new PredicatePlacement(context, simplifier, false).place(plan, TRUE);
    }

    /**
     * Also uses the predicates that the connectors guarantee for the rows of their tables
     */
    static PlanNode placeTablePredicates(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        return new PredicatePlacement(context, simplifier, true).place(plan, TRUE);
    }

    /**
     * Whether a predicate can be moved below the projection without repeating the work of the projection
     */
    static boolean isInliningCandidate(Expression expression, ProjectNode project)
    {
        Assignments assignments = project.getAssignments();
        Set<Symbol> seen = new HashSet<>();
        for (Symbol symbol : SymbolsExtractor.extractAll(expression)) {
            Expression assignment = assignments.get(symbol);
            // A symbol without an assignment comes from a query around this one
            if (assignment != null && !(assignment instanceof Constant) && !(assignment instanceof Reference) && !seen.add(symbol)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns the simplified plan with the predicate applied to its rows
     */
    private PlanNode place(PlanNode node, Expression inheritedPredicate)
    {
        return switch (node) {
            // A predicate that could fail for a row that the barrier hides would tell about this row
            case FilterNode filter when isSecurityBarrier(filter) -> placeSplit(filter, inheritedPredicate, conjunct -> isLeakproof(plannerContext, session, conjunct), Function.identity());
            case FilterNode filter -> placeFilter(filter, inheritedPredicate);
            case ProjectNode project -> placeProject(project, inheritedPredicate);
            case JoinNode join -> placeJoin(join, inheritedPredicate);
            case SemiJoinNode semiJoin -> placeSemiJoin(semiJoin, inheritedPredicate);
            case AggregationNode aggregation -> placeAggregation(aggregation, inheritedPredicate);
            case UnionNode union -> placeUnion(union, inheritedPredicate);
            case UnnestNode unnest -> placeUnnest(unnest, inheritedPredicate);
            // A deterministic function of the partitioning columns has the same value for all the rows of a partition
            case WindowNode window -> placeSplit(window, inheritedPredicate, onlyUses(window.getPartitionBy()), Function.identity());
            case TopNRankingNode topNRanking -> placeSplit(topNRanking, inheritedPredicate, onlyUses(topNRanking.getPartitionBy()), Function.identity());
            case MarkDistinctNode markDistinct -> placeSplit(markDistinct, inheritedPredicate, onlyUses(markDistinct.getDistinctSymbols()), Function.identity());
            case GroupIdNode groupId -> placeGroupId(groupId, inheritedPredicate);
            case SortNode _ -> placeSplit(node, inheritedPredicate, _ -> true, Function.identity());
            case SampleNode sample when sample.getSampleType() == BERNOULLI -> placeBernoulliSample(sample, inheritedPredicate);
            // A system sample drops whole splits before their rows are read
            case SampleNode sample -> placeSplit(sample, inheritedPredicate, _ -> true, Function.identity());
            case AssignUniqueId assignUniqueId -> placeSplit(assignUniqueId, inheritedPredicate, conjunct -> !extractUnique(conjunct).contains(assignUniqueId.getIdColumn()), Function.identity());
            case TableScanNode tableScan -> filter(tableScan, simplify(inheritedPredicate));
            default -> placeSplit(node, inheritedPredicate, _ -> false, Function.identity());
        };
    }

    static Predicate<Expression> onlyUses(List<Symbol> symbols)
    {
        Set<Symbol> symbolSet = ImmutableSet.copyOf(symbols);
        return conjunct -> isDeterministic(conjunct) && symbolSet.containsAll(extractUnique(conjunct));
    }

    /**
     * Moves the conjuncts that commute with a node below it, and leaves the others above it
     */
    private PlanNode placeSplit(PlanNode node, Expression predicate, Predicate<Expression> commutes, Function<Expression, Expression> toSource)
    {
        if (node.getSources().isEmpty()) {
            return filter(node, predicate);
        }

        Expression sourcePredicate = TRUE;
        Expression remaining = predicate;
        if (!predicate.equals(TRUE)) {
            List<Expression> below = new ArrayList<>();
            List<Expression> above = new ArrayList<>();
            for (Expression conjunct : extractConjuncts(predicate)) {
                (commutes.test(conjunct) ? below : above).add(conjunct);
            }
            sourcePredicate = toSource.apply(combineConjuncts(below));
            remaining = combineConjuncts(above);
        }

        ImmutableList.Builder<PlanNode> sources = ImmutableList.builderWithExpectedSize(node.getSources().size());
        for (PlanNode source : node.getSources()) {
            sources.add(place(source, sourcePredicate));
        }
        return filter(replaceChildren(node, sources.build()), remaining);
    }

    /**
     * Moves a predicate below a sample, unless it could fail for a row that is not part of the sample. Such a predicate
     * becomes one condition with the random choice of the row, because the parts of a filter can move away from each other.
     */
    private PlanNode placeBernoulliSample(SampleNode sample, Expression predicate)
    {
        Expression unsafePredicate = filterConjuncts(predicate, this::isUnsafeToPushDown);
        if (unsafePredicate.equals(TRUE)) {
            return placeSplit(sample, predicate, _ -> true, Function.identity());
        }
        PlanNode source = place(sample.getSource(), filterConjuncts(predicate, conjunct -> !isUnsafeToPushDown(conjunct)));
        return filter(source, ifExpression(LimitLowering.isInBernoulliSample(sample, context), unsafePredicate, FALSE));
    }

    /**
     * Leaves a predicate above a node that it does not move through
     */
    private PlanNode filter(PlanNode source, Expression predicate)
    {
        PlanNode simplified = simplifier.simplify(source);
        if (predicate.equals(TRUE)) {
            return pushAggregationThroughOuterJoin(simplified).orElse(simplified);
        }
        PlanNode result = simplifier.simplify(new FilterNode(context.nextId(), simplified, predicate));
        if (!(result instanceof FilterNode filter) || isSecurityBarrier(filter)) {
            return result;
        }
        // Each of these moves a part of the predicate that has just come to rest further down
        return AggregationFilterPushdown.pushFilter(filter, plannerContext, session, context.idAllocator())
                .or(() -> inlineProject(filter))
                .map(plan -> place(plan, TRUE))
                // The predicate can turn the outer join into an inner join, which must be tried first
                .or(() -> pushAggregationThroughOuterJoin(filter.getSource())
                        .map(plan -> place(plan, filter.getPredicate())))
                .orElse(filter);
    }

    private Optional<PlanNode> pushAggregationThroughOuterJoin(PlanNode node)
    {
        if (!isPushAggregationThroughOuterJoin(session) || !(node instanceof AggregationNode aggregation)) {
            return Optional.empty();
        }
        return AggregationOverOuterJoin.pushThroughOuterJoin(
                        aggregation,
                        UnaryOperator.identity(),
                        PredicatePlacement::isDistinct,
                        context.symbolAllocator(),
                        context.idAllocator())
                .map(simplifier::simplify);
    }

    private static boolean isDistinct(PlanNode node)
    {
        return switch (node) {
            case AggregationNode _, AssignUniqueId _, DistinctLimitNode _, EnforceSingleRowNode _ -> true;
            case FilterNode filter -> isDistinct(filter.getSource());
            case ValuesNode values -> values.getRowCount() <= 1;
            case LimitNode limit -> limit.getCount() <= 1;
            case TopNNode topN -> topN.getCount() <= 1;
            default -> false;
        };
    }

    private Optional<PlanNode> inlineProject(FilterNode filter)
    {
        if (!(filter.getSource() instanceof ProjectNode project)) {
            return Optional.empty();
        }
        return FilterRewrites.inlineProject(filter, project, context.idAllocator());
    }

    private Expression simplifyFilterPredicate(Expression predicate)
    {
        return simplify(FilterRewrites.simplifyPredicate(predicate, context.metadata(), context.session()).orElse(predicate));
    }

    private PlanNode placeFilter(FilterNode filter, Expression inheritedPredicate)
    {
        Expression predicate = simplifyFilterPredicate(filter.getPredicate());
        return place(filter.getSource(), combineConjuncts(predicate, inheritedPredicate));
    }

    private PlanNode placeProject(ProjectNode project, Expression inheritedPredicate)
    {
        Assignments assignments = project.getAssignments();
        List<Expression> below = new ArrayList<>();
        List<Expression> above = new ArrayList<>();
        for (Expression conjunct : extractConjuncts(inheritedPredicate)) {
            if (canMoveBelow(conjunct, project)) {
                below.add(simplifyFilterPredicate(inlineSymbols(assignments.assignments(), conjunct)));
            }
            else {
                above.add(conjunct);
            }
        }
        PlanNode source = place(project.getSource(), combineConjuncts(below));
        return filter(replaceChildren(project, ImmutableList.of(source)), combineConjuncts(above));
    }

    static boolean canMoveBelow(Expression conjunct, ProjectNode project)
    {
        return usesDeterministicAssignments(conjunct, project.getAssignments()) && isInliningCandidate(conjunct, project);
    }

    /**
     * Whether a conjunct can move below the window that is below it, maybe with projections in between
     */
    static boolean canMoveBelowWindow(Expression conjunct, PlanNode source)
    {
        return switch (source) {
            case ProjectNode project -> canMoveBelow(conjunct, project) && canMoveBelowWindow(inlineSymbols(project.getAssignments().assignments(), conjunct), project.getSource());
            case WindowNode window -> onlyUses(window.getPartitionBy()).test(conjunct);
            default -> false;
        };
    }

    private static boolean usesDeterministicAssignments(Expression conjunct, Assignments assignments)
    {
        for (Symbol symbol : extractUnique(conjunct)) {
            Expression assignment = assignments.get(symbol);
            if (assignment == null || !isDeterministic(assignment)) {
                return false;
            }
        }
        return true;
    }

    private PlanNode placeGroupId(GroupIdNode groupId, Expression inheritedPredicate)
    {
        // A grouping column that is not in all the grouping sets is null in the rows of the other sets
        Set<Symbol> commonColumns = groupId.getCommonGroupingColumns();
        Map<Symbol, Reference> inputs = groupId.getGroupingColumns().entrySet().stream()
                .filter(entry -> commonColumns.contains(entry.getKey()))
                .collect(toImmutableMap(Map.Entry::getKey, entry -> entry.getValue().toSymbolReference()));
        return placeSplit(
                groupId,
                inheritedPredicate,
                conjunct -> isDeterministic(conjunct) && inputs.keySet().containsAll(extractUnique(conjunct)),
                predicate -> inlineSymbols(inputs, predicate));
    }

    private PlanNode placeUnion(UnionNode union, Expression inheritedPredicate)
    {
        ImmutableList.Builder<PlanNode> sources = ImmutableList.builderWithExpectedSize(union.getSources().size());
        for (int i = 0; i < union.getSources().size(); i++) {
            sources.add(place(union.getSources().get(i), inlineSymbols(union.sourceSymbolMap(i), inheritedPredicate)));
        }
        return simplifier.simplify(replaceChildren(union, sources.build()));
    }

    private PlanNode placeJoin(JoinNode original, Expression inheritedPredicate)
    {
        // A predicate that no row with nulls passes makes an outer join an inner join
        JoinNode node = unusedOuterJoinRows.remove(original, inheritedPredicate);
        PlanNode left = node.getLeft();
        PlanNode right = node.getRight();
        List<Symbol> leftSymbols = left.getOutputSymbols();
        List<Symbol> rightSymbols = right.getOutputSymbols();
        Expression joinPredicate = joinSplitter.extractJoinPredicate(node);
        Expression leftEffectivePredicate = effectivePredicate.apply(left);
        Expression rightEffectivePredicate = effectivePredicate.apply(right);

        JoinPredicates predicates = switch (node.getType()) {
            case INNER -> joinSplitter.splitInnerJoin(
                    inheritedPredicate,
                    leftEffectivePredicate,
                    rightEffectivePredicate,
                    joinPredicate,
                    leftSymbols,
                    rightSymbols,
                    (conjunct, rewritten) -> sidePredicates.splitStraddlingConjunct(conjunct, rewritten, left, right));
            // A mark join outputs each row of one side once, with the columns of a match or nulls
            case LEFT, LEFT_MARK -> joinSplitter.splitOuterJoin(inheritedPredicate, leftEffectivePredicate, rightEffectivePredicate, joinPredicate, leftSymbols, rightSymbols, conjunct -> sidePredicates.innerConditions(conjunct, right));
            case RIGHT, RIGHT_MARK -> joinSplitter.splitOuterJoin(inheritedPredicate, rightEffectivePredicate, leftEffectivePredicate, joinPredicate, rightSymbols, leftSymbols, conjunct -> sidePredicates.innerConditions(conjunct, left)).swapSides();
            case FULL -> new JoinPredicates(TRUE, TRUE, joinPredicate, inheritedPredicate);
            // The outer side is the side in the output. An anti join outputs its rows that miss a join condition, so just
            // like for an outer join a condition on them has to stay in the join. A semi join shares that path.
            case LEFT_SEMI, LEFT_ANTI -> joinSplitter.splitSemiOrAntiJoin(inheritedPredicate, leftEffectivePredicate, rightEffectivePredicate, joinPredicate, leftSymbols, rightSymbols, conjunct -> sidePredicates.innerConditions(conjunct, right));
            case RIGHT_SEMI, RIGHT_ANTI -> joinSplitter.splitSemiOrAntiJoin(inheritedPredicate, rightEffectivePredicate, leftEffectivePredicate, joinPredicate, rightSymbols, leftSymbols, conjunct -> sidePredicates.innerConditions(conjunct, left)).swapSides();
        };

        predicates = sidePredicates.addBounds(node, predicates, leftEffectivePredicate, rightEffectivePredicate, joinPredicate, inheritedPredicate);

        JoinCondition condition = splitJoinCondition(node, predicates.join());
        Expression joinFilter = condition.filter();
        Expression postJoinPredicate = predicates.postJoin();
        if (node.getType() == INNER && condition.criteria().isEmpty()) {
            // A join without an equality runs as a cross join followed by a filter
            postJoinPredicate = combineConjuncts(postJoinPredicate, joinFilter);
            joinFilter = TRUE;
        }

        PlanNode newLeft = place(withProjections(left, condition.leftProjections()), predicates.left());
        PlanNode newRight = place(withProjections(right, condition.rightProjections()), predicates.right());
        Set<Symbol> required = ImmutableSet.<Symbol>builder()
                .addAll(original.getOutputSymbols())
                .addAll(extractUnique(postJoinPredicate))
                .build();
        PlanNode join = new JoinNode(
                node.getId(),
                node.getType(),
                newLeft,
                newRight,
                condition.criteria(),
                node.getType().outputsOnlyRight() ? ImmutableList.of() : filteredCopy(newLeft.getOutputSymbols(), required::contains),
                node.getType().outputsOnlyLeft() ? ImmutableList.of() : filteredCopy(newRight.getOutputSymbols(), required::contains),
                node.isMaySkipOutputDuplicates(),
                joinFilter.equals(TRUE) ? Optional.empty() : Optional.of(joinFilter),
                node.getDistributionType(),
                node.isSpillable(),
                node.getDynamicFilters(),
                node.getReorderJoinStatsAndCost());
        PlanNode output = filter(join, postJoinPredicate);
        if (output.getOutputSymbols().size() != original.getOutputSymbols().size()) {
            output = simplifier.simplify(new ProjectNode(context.nextId(), output, Assignments.identity(original.getOutputSymbols())));
        }
        return output;
    }

    /**
     * Splits the condition of a join into equalities of columns, which can be the keys of a hash join, and a filter
     */
    private JoinCondition splitJoinCondition(JoinNode join, Expression joinPredicate)
    {
        List<Symbol> leftSymbols = join.getLeft().getOutputSymbols();
        List<Symbol> rightSymbols = join.getRight().getOutputSymbols();
        Set<Symbol> leftScope = ImmutableSet.copyOf(leftSymbols);
        Set<Symbol> rightScope = ImmutableSet.copyOf(rightSymbols);
        Assignments.Builder leftProjections = Assignments.builder().putIdentities(leftSymbols);
        Assignments.Builder rightProjections = Assignments.builder().putIdentities(rightSymbols);
        List<EquiJoinClause> criteria = new ArrayList<>();
        List<Expression> filterConjuncts = new ArrayList<>();
        for (Expression conjunct : extractConjuncts(simplify(joinPredicate))) {
            // The sides of a criterion are projected below the join, so are evaluated for rows without a match as well
            boolean canProjectBelowJoin = !join.getType().isSemiOrAnti() || !isUnsafeToPushDown(conjunct);
            if (!canProjectBelowJoin || !joinEqualityExpression(conjunct, leftScope, rightScope)) {
                filterConjuncts.add(conjunct);
                continue;
            }

            Comparison equality = matchComparison(conjunct);
            boolean alignedComparison = leftScope.containsAll(extractUnique(equality.left()));
            Expression leftExpression = alignedComparison ? equality.left() : equality.right();
            Expression rightExpression = alignedComparison ? equality.right() : equality.left();
            Map<Expression, Expression> keys = ImmutableMap.of(leftExpression, rightExpression);
            if (equality.operator() == IDENTICAL) {
                // A hash join does not match nulls, so replace them, and compare separately what was null
                Constant replacement = anyValue(leftExpression.type()).orElseThrow();
                keys = ImmutableMap.of(
                        new Coalesce(leftExpression, replacement), new Coalesce(rightExpression, replacement),
                        new IsNull(leftExpression), new IsNull(rightExpression));
            }
            keys.forEach((leftKey, rightKey) -> {
                Symbol leftSymbol = symbolForExpression(leftKey);
                if (!leftScope.contains(leftSymbol)) {
                    leftProjections.put(leftSymbol, leftKey);
                }
                Symbol rightSymbol = symbolForExpression(rightKey);
                if (!rightScope.contains(rightSymbol)) {
                    rightProjections.put(rightSymbol, rightKey);
                }
                criteria.add(new EquiJoinClause(leftSymbol, rightSymbol));
            });
        }
        if ((join.getType().isSemiOrAnti() || join.getType().isMark()) && criteria.isEmpty()) {
            // The equalities were all replaced, for example by comparisons of each side to the same constant
            criteria.addAll(join.getCriteria());
        }
        boolean sameCriteria = ImmutableSet.copyOf(criteria).equals(ImmutableSet.copyOf(join.getCriteria()));
        return new JoinCondition(
                sameCriteria ? join.getCriteria() : criteria,
                combineConjuncts(filterConjuncts),
                leftProjections.build(),
                rightProjections.build());
    }

    /**
     * @param leftProjections the columns of the left side, and what the criteria compute from them
     * @param rightProjections the columns of the right side, and what the criteria compute from them
     */
    private record JoinCondition(List<EquiJoinClause> criteria, Expression filter, Assignments leftProjections, Assignments rightProjections) {}

    private PlanNode withProjections(PlanNode source, Assignments projections)
    {
        if (projections.size() == source.getOutputSymbols().size()) {
            return source;
        }
        return new ProjectNode(context.nextId(), source, projections);
    }

    private PlanNode placeSemiJoin(SemiJoinNode node, Expression inheritedPredicate)
    {
        if (!extractConjuncts(inheritedPredicate).contains(node.getSemiJoinOutput().toSymbolReference())) {
            return placeMarkingSemiJoin(node, inheritedPredicate);
        }
        // The writer of a DELETE or UPDATE finds the scan of the changed table through the semi join
        boolean readsChangedTable = searchFrom(node.getSource())
                .where(source -> source instanceof TableScanNode tableScan && tableScan.isUpdateTarget())
                .matches();
        if (isRewriteFilteringSemiJoinToInnerJoin(session) && !readsChangedTable) {
            return replaceWithInnerJoin(node, inheritedPredicate);
        }
        return placeFilteringSemiJoin(node, inheritedPredicate);
    }

    /**
     * A semi join whose misses are all dropped is an inner join with the distinct rows of its filtering side.
     */
    private PlanNode replaceWithInnerJoin(SemiJoinNode semiJoin, Expression inheritedPredicate)
    {
        Reference match = semiJoin.getSemiJoinOutput().toSymbolReference();
        List<Expression> conjuncts = extractConjuncts(inheritedPredicate).stream()
                .filter(conjunct -> !conjunct.equals(match))
                .map(conjunct -> inlineSymbols(symbol -> symbol.equals(semiJoin.getSemiJoinOutput()) ? TRUE : symbol.toSymbolReference(), conjunct))
                .collect(toImmutableList());
        PlanNode join = new JoinNode(
                semiJoin.getId(),
                INNER,
                semiJoin.getSource(),
                singleAggregation(
                        context.nextId(),
                        semiJoin.getFilteringSource(),
                        ImmutableMap.of(),
                        singleGroupingSet(ImmutableList.of(semiJoin.getFilteringSourceJoinSymbol()))),
                ImmutableList.of(new EquiJoinClause(semiJoin.getSourceJoinSymbol(), semiJoin.getFilteringSourceJoinSymbol())),
                semiJoin.getSource().getOutputSymbols(),
                ImmutableList.of(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        return simplifier.simplify(new ProjectNode(
                context.nextId(),
                place(join, combineConjuncts(conjuncts)),
                Assignments.builder()
                        .putIdentities(join.getOutputSymbols())
                        .put(semiJoin.getSemiJoinOutput(), TRUE)
                        .build()));
    }

    private PlanNode placeMarkingSemiJoin(SemiJoinNode node, Expression inheritedPredicate)
    {
        PlanNode filteringSource = place(node.getFilteringSource(), TRUE);
        SplitPredicate split = splitter.splitMarkingSemiJoin(inheritedPredicate, ImmutableSet.copyOf(node.getSource().getOutputSymbols()));
        PlanNode source = place(node.getSource(), split.below());
        return filter(replaceChildren(node, ImmutableList.of(source, filteringSource)), split.above());
    }

    private PlanNode placeFilteringSemiJoin(SemiJoinNode node, Expression inheritedPredicate)
    {
        JoinPredicates predicates = joinSplitter.splitFilteringSemiJoin(
                node,
                inheritedPredicate,
                effectivePredicate.apply(node.getSource()),
                effectivePredicate.apply(node.getFilteringSource()));
        PlanNode source = place(node.getSource(), predicates.left());
        PlanNode filteringSource = place(node.getFilteringSource(), predicates.right());
        return filter(replaceChildren(node, ImmutableList.of(source, filteringSource)), predicates.postJoin());
    }

    private PlanNode placeAggregation(AggregationNode node, Expression inheritedPredicate)
    {
        if (node.hasEmptyGroupingSet()) {
            // TODO: in case of grouping sets, we should be able to push the filters over grouping keys below the aggregation
            // and also preserve the filter above the aggregation if it has an empty grouping set
            return placeSplit(node, inheritedPredicate, _ -> false, Function.identity());
        }

        SplitPredicate split = splitter.splitAtAggregation(node, inheritedPredicate);
        Expression unsafePredicate = filterConjuncts(inheritedPredicate, this::isUnsafeToPushDown);
        if (!split.above().equals(TRUE) && !unsafePredicate.equals(TRUE)) {
            // The predicate that stays can drop a group that the other one would fail for
            split = splitter.splitAtAggregation(node, filterConjuncts(inheritedPredicate, conjunct -> !isUnsafeToPushDown(conjunct)));
            split = new SplitPredicate(split.below(), addUnsafePredicate(node, split.above(), unsafePredicate));
        }

        PlanNode rewrittenSource = place(node.getSource(), split.below());

        PlanNode aggregation = node;
        if (rewrittenSource != node.getSource()) {
            aggregation = AggregationNode.builderFrom(node)
                    .setSource(rewrittenSource)
                    .setPreGroupedSymbols(ImmutableList.of())
                    .build();
        }
        return filter(aggregation, split.above());
    }

    /**
     * Adds a predicate that could fail to the predicate that stays above an aggregation. A part that only reads the grouping
     * keys checks for itself that the group passes the other parts. A conjunction can evaluate it also if another part is null,
     * and it would move below the aggregation later, if the other parts turn out to be true for all groups.
     */
    private Expression addUnsafePredicate(AggregationNode node, Expression remaining, Expression unsafePredicate)
    {
        Predicate<Expression> onlyUsesKeys = onlyUses(node.getGroupingKeys());
        Predicate<Expression> canMoveBelow = conjunct -> onlyUsesKeys.test(conjunct) && node.getGroupIdSymbol().stream().noneMatch(extractUnique(conjunct)::contains);
        Expression movable = filterConjuncts(unsafePredicate, canMoveBelow);
        Expression others = combineConjuncts(remaining, filterConjuncts(unsafePredicate, canMoveBelow.negate()));
        if (movable.equals(TRUE) || others.equals(TRUE)) {
            return combineConjuncts(others, movable);
        }
        // A random condition must only run once
        return combineConjuncts(filterDeterministicConjuncts(others), ifExpression(others, movable, FALSE));
    }

    private PlanNode placeUnnest(UnnestNode node, Expression inheritedPredicate)
    {
        if (node.getJoinType() == RIGHT || node.getJoinType() == FULL) {
            return placeSplit(node, inheritedPredicate, _ -> false, Function.identity());
        }

        // TODO for LEFT or INNER join type, push down UnnestNode's filter on replicate symbols
        SplitPredicate split = splitter.splitByScope(inheritedPredicate, ImmutableSet.copyOf(node.getReplicateSymbols()));
        PlanNode source = place(node.getSource(), split.below());
        return filter(replaceChildren(node, ImmutableList.of(source)), split.above());
    }

    private boolean joinEqualityExpression(Expression expression, Collection<Symbol> leftSymbols, Collection<Symbol> rightSymbols)
    {
        // At this point in time, our join predicates need to be deterministic
        return matchComparison(expression) instanceof Comparison comparison
                && isHashable(comparison)
                && isDeterministic(expression)
                && comparesJoinSides(comparison, leftSymbols, rightSymbols);
    }

    private static boolean isHashable(Comparison comparison)
    {
        return switch (comparison.operator()) {
            case EQUAL -> true;
            // This needs a value to replace a null with. There is none for a type with values that differ from themselves for =.
            case IDENTICAL -> anyValue(comparison.left().type()).isPresent();
            case NOT_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL -> false;
        };
    }

    private Symbol symbolForExpression(Expression expression)
    {
        if (expression instanceof Reference reference) {
            return Symbol.from(reference);
        }

        return context.symbolAllocator().newSymbol(expression);
    }

    private boolean isUnsafeToPushDown(Expression expression)
    {
        return joinSplitter.isUnsafeToPushDown(expression);
    }

    private Expression simplify(Expression expression)
    {
        return context.expressions().simplify(expression);
    }
}
