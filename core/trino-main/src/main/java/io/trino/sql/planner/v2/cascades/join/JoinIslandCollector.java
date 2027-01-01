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
package io.trino.sql.planner.v2.cascades.join;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IrExpressions.Comparison.Equal;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.MemoBuilder;
import io.trino.sql.planner.v2.cascades.cost.CascadesCostModel;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.join.JoinConflictDetector.Kind;
import io.trino.sql.planner.v2.cascades.join.NonInnerJoin.DirectSemiJoin;
import io.trino.sql.planner.v2.cascades.join.NonInnerJoin.MarkIn;
import io.trino.sql.planner.v2.cascades.join.NonInnerJoin.OuterJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.SymbolEquivalences;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.Int2LongMap;
import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.ToIntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isUnsafePushdownAllowed;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.PlanCopier.copyPlan;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT_MARK;
import static io.trino.sql.planner.v2.analysis.RepeatablePlans.findUnrepeatable;
import static io.trino.sql.planner.v2.cascades.join.JoinHypergraph.MAX_RELATIONS;
import static io.trino.sql.planner.v2.normalization.ColumnPruner.pruneColumns;
import static java.util.Objects.requireNonNull;

/**
 * Turns a tree of joins into a {@link JoinIsland}, and adds its join orders to the memo.
 * <p>
 * Filters and projections that only drop symbols do not end an island. Everything else does, and becomes one of the
 * relations. This includes what a semi or anti join looks for matches in, because nothing in it can trade places
 * with a join outside of it.
 * <p>
 * Other projections between two joins are first moved out of the way, down to the table that they read. This
 * is not possible if they read both sides of a join, if there is an outer join, or if one of their expressions
 * may fail or is random. The expressions are then computed for all rows of the table, even if the new join order does
 * not need this. The search does not compare the two, since expressions are mostly cheap compared to a better join order.
 * <p>
 * An expression that may fail, like a cast of a string to a number, waits for the same relations as in the
 * query. The joins below it could drop the rows that it would fail for.
 */
public final class JoinIslandCollector
{
    private final MemoBuilder memo;
    private final PlannerContext plannerContext;
    private final Session session;
    private final CascadesSettings settings;
    private final CascadesCostModel costModel;
    private final SymbolAllocator symbolAllocator;
    private final PlanNodeIdAllocator idAllocator;
    private final ProjectionPushDown projectionPushDown;
    private final BooleanSupplier timeout;
    private final ToIntFunction<PlanNode> ingester;
    private final OuterJoinSimplifier outerJoinSimplifier;

    private final IntArrayList groups = new IntArrayList();
    // The plan of each relation
    private final List<PlanNode> relationPlans = new ArrayList<>();
    private final List<JoinPredicate> predicates = new ArrayList<>();
    private SymbolEquivalences equalities = SymbolEquivalences.none();
    private final List<NonInnerJoin> nonInnerJoins = new ArrayList<>();
    private final JoinConflictDetector conflictDetector = new JoinConflictDetector();
    private final List<JoinPair> queryOrder = new ArrayList<>();
    // The relations that have to be joined to know the match column of each semi join
    private final Int2LongMap matchRelations = new Int2LongOpenHashMap();

    /**
     * @param timeout returns whether to stop looking for more join orders
     * @param ingester adds a relation to the memo, and returns its group
     */
    public JoinIslandCollector(MemoBuilder memo, PlannerContext plannerContext, Session session, CascadesSettings settings, CascadesCostModel costModel, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator, BooleanSupplier timeout, ToIntFunction<PlanNode> ingester)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.settings = requireNonNull(settings, "settings is null");
        this.costModel = requireNonNull(costModel, "costModel is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.projectionPushDown = new ProjectionPushDown(idAllocator);
        this.timeout = requireNonNull(timeout, "timeout is null");
        this.ingester = requireNonNull(ingester, "ingester is null");
        this.outerJoinSimplifier = new OuterJoinSimplifier(plannerContext, session, symbolAllocator);
    }

    /**
     * Returns the size of the island that a node is the top of, or 1 if the node is not a join that can be
     * reordered. This does not include the joins below a projection that could be moved. A join that would make
     * its island too large keeps its place, and its inputs are islands of their own.
     */
    public static int countRelations(PlanNode node)
    {
        return switch (node) {
            case JoinNode join when canReorder(join) && keepsOneSide(join) -> limitRelations(countRelations(keepLeft(join).getLeft()) + 1);
            case JoinNode join when canReorder(join) -> limitRelations(countRelations(join.getLeft()) + countRelations(join.getRight()));
            case SemiJoinNode semiJoin -> limitRelations(countRelations(semiJoin.getSource()) + 1);
            case FilterNode filter when isDeterministic(filter.getPredicate()) -> countRelations(filter.getSource());
            case ProjectNode project when project.isIdentity() -> countRelations(project.getSource());
            default -> 1;
        };
    }

    private static int limitRelations(int relations)
    {
        return relations <= MAX_RELATIONS ? relations : 1;
    }

    private static boolean canReorder(JoinNode join)
    {
        return !join.isMaySkipOutputDuplicates() && join.getFilter().stream().allMatch(DeterminismEvaluator::isDeterministic);
    }

    /**
     * Returns whether a join keeps the rows of one side, each at most once, and matches them against a subquery
     */
    private static boolean keepsOneSide(JoinNode join)
    {
        return join.getType().isSemiOrAnti() || join.getType().isMark();
    }

    /**
     * Returns a semi, anti or mark join that keeps rows of its left side.
     */
    private static JoinNode keepLeft(JoinNode join)
    {
        return join.getType().outputsOnlyRight() || join.getType() == RIGHT_MARK ? join.flipChildren() : join;
    }

    public int ingest(PlanNode node)
    {
        collect(pushProjections(node), ImmutableList.of());

        // Predicates that need a single relation are evaluated right there
        IntImmutableList relations = new IntImmutableList(IntStream.range(0, groups.size())
                .map(relation -> filter(relationConjuncts(relation), groups.getInt(relation)))
                .toArray());
        List<JoinPredicate> joinPredicates = predicates.stream()
                .filter(predicate -> Long.bitCount(predicate.relations()) > 1)
                .collect(toImmutableList());

        JoinIsland island = new JoinIsland(
                relations,
                equalities,
                joinPredicates,
                nonInnerJoins,
                queryOrder,
                memo.symbols().set(node.getOutputSymbols()),
                repeatableRelations());
        return JoinIslandPlanner.plan(island, memo, settings, costModel, this::readDistinctKeys, timeout);
    }

    /**
     * Returns the relations that it can be useful to read again, which takes others that share a key. This saves asking the
     * connector about most tables.
     */
    private long repeatableRelations()
    {
        if (equalities.classes().stream().noneMatch(equal -> Long.bitCount(relationsOf(equal)) > 2)) {
            return 0;
        }
        return IntStream.range(0, groups.size())
                .filter(relation -> isRepeatable(relationPlans.get(relation)))
                .mapToLong(relation -> 1L << relation)
                .reduce(0, (left, right) -> left | right);
    }

    /**
     * Returns whether a plan only reads a table, and returns the same rows each time. A connector may have taken over a limit
     * or a sample, which can return other rows when other columns are read.
     */
    private boolean isRepeatable(PlanNode plan)
    {
        PlanNode node = plan;
        while (node instanceof FilterNode || node instanceof ProjectNode) {
            node = getOnlyElement(node.getSources());
        }
        return node instanceof TableScanNode scan &&
                plannerContext.getMetadata().allowSplittingReadIntoMultipleSubQueries(session, scan.getTable()) &&
                findUnrepeatable(plan, ImmutableSet.copyOf(plan.getOutputSymbols())).isEmpty();
    }

    private int readDistinctKeys(long relations, int key)
    {
        PlanNode joined = IntStream.range(0, groups.size())
                .filter(relation -> (relations & (1L << relation)) != 0)
                .mapToObj(relationPlans::get)
                .reduce(this::crossJoin)
                .orElseThrow();
        List<Expression> conjuncts = conjunctsOf(relations);
        if (!conjuncts.isEmpty()) {
            joined = new FilterNode(idAllocator.getNextId(), joined, combineConjuncts(conjuncts));
        }
        Symbol symbol = memo.symbols().symbol(key);
        PlanNode keys = singleAggregation(
                idAllocator.getNextId(),
                joined,
                ImmutableMap.of(),
                singleGroupingSet(ImmutableList.of(symbol)));
        keys = pruneColumns(keys, plannerContext.getMetadata(), session, idAllocator);
        return ingester.applyAsInt(copyPlan(keys, ImmutableList.of(symbol), symbolAllocator, idAllocator).getNode());
    }

    private PlanNode crossJoin(PlanNode left, PlanNode right)
    {
        return new JoinNode(
                idAllocator.getNextId(),
                INNER,
                left,
                right,
                ImmutableList.of(),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    /**
     * Returns the conjuncts that can be evaluated on an inner join of some relations.
     */
    private List<Expression> conjunctsOf(long relations)
    {
        SymbolSet symbols = outputSymbols(relations);
        ImmutableList.Builder<Expression> result = ImmutableList.builder();
        for (SymbolSet equal : equalities.classes()) {
            SymbolSet members = equal.intersect(symbols);
            members.stream()
                    .skip(1)
                    .mapToObj(symbol -> equal(memo.symbols().symbol(members.first()), memo.symbols().symbol(symbol)))
                    .forEach(result::add);
        }
        predicates.stream()
                .filter(predicate -> (predicate.relations() & ~relations) == 0)
                .map(JoinPredicate::expression)
                .forEach(result::add);
        return result.build();
    }

    /**
     * Moves projections below the joins they are above, unless this leaves an island that is smaller than before.
     */
    private PlanNode pushProjections(PlanNode node)
    {
        PlanNode result = switch (node) {
            case ProjectNode project when !project.isIdentity() -> {
                if (countRelations(project.getSource()) == 1 || project.getAssignments().expressions().stream().anyMatch(this::mayFail)) {
                    yield project;
                }
                PlanNode source = pushProjections(project.getSource());
                yield projectionPushDown.pushThroughJoin(project.getAssignments(), source)
                        .map(this::pushProjections)
                        // Halfway down, the projection would separate joins that were in one island
                        .filter(pushed -> countRelations(pushed) >= countRelations(source))
                        .orElse(project);
            }
            case JoinNode join when canReorder(join) && keepsOneSide(join) -> {
                JoinNode semiJoin = keepLeft(join);
                yield semiJoin.replaceChildren(ImmutableList.of(pushProjections(semiJoin.getLeft()), semiJoin.getRight()));
            }
            case JoinNode join when canReorder(join) -> join.replaceChildren(ImmutableList.of(pushProjections(join.getLeft()), pushProjections(join.getRight())));
            case SemiJoinNode semiJoin -> semiJoin.replaceChildren(ImmutableList.of(pushProjections(semiJoin.getSource()), semiJoin.getFilteringSource()));
            case FilterNode _, ProjectNode _ -> node.replaceChildren(ImmutableList.of(pushProjections(getOnlyElement(node.getSources()))));
            default -> node;
        };
        return countRelations(result) >= countRelations(node) ? result : node;
    }

    /**
     * Adds a node to the island, and returns the relations below it.
     *
     * @param conditions conjuncts that drop every row of the node for which they are not true
     */
    private long collect(PlanNode node, List<Expression> conditions)
    {
        if (countRelations(node) == 1) {
            return addRelation(node);
        }
        return switch (node) {
            case JoinNode join when keepsOneSide(join) -> collectDirectSemiJoin(keepLeft(join), conditions);
            case JoinNode join -> collectJoin(join, conditions);
            case SemiJoinNode semiJoin -> collectSemiJoin(semiJoin, conditions);
            case FilterNode filter -> {
                long relations = collect(filter.getSource(), concat(conditions, extractConjuncts(filter.getPredicate())));
                addPredicate(filter.getPredicate(), relations);
                yield relations;
            }
            case ProjectNode project -> collect(project.getSource(), conditions);
            default -> throw new IllegalStateException("Unexpected node in a join island: " + node.getClass().getSimpleName());
        };
    }

    private long addRelation(PlanNode node)
    {
        groups.add(ingester.applyAsInt(node));
        relationPlans.add(node);
        return 1L << (groups.size() - 1);
    }

    private long collectJoin(JoinNode join, List<Expression> conditions)
    {
        List<Expression> joinConditions = joinConditions(join);
        JoinType type = outerJoinSimplifier.simplify(join, conditions);
        // The conditions also hold for the rows of an input, unless the join adds rows of nulls for it
        long left = collect(join.getLeft(), switch (type) {
            case INNER -> concat(conditions, joinConditions);
            case LEFT -> conditions;
            case RIGHT -> joinConditions;
            case FULL -> ImmutableList.of();
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> throw new IllegalStateException("not an inner or outer join: " + type);
        });
        long right = collect(join.getRight(), switch (type) {
            case INNER -> concat(conditions, joinConditions);
            case LEFT -> joinConditions;
            case RIGHT -> conditions;
            case FULL -> ImmutableList.of();
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> throw new IllegalStateException("not an inner or outer join: " + type);
        });
        queryOrder.add(new JoinPair(left, right));

        IntImmutableList leftKeys = memo.symbols().ids(Lists.transform(join.getCriteria(), EquiJoinClause::getLeft));
        IntImmutableList rightKeys = memo.symbols().ids(Lists.transform(join.getCriteria(), EquiJoinClause::getRight));
        switch (type) {
            case INNER -> {
                joinConditions.forEach(condition -> addPredicate(condition, left | right));
                conflictDetector.addInnerJoin(left, right);
            }
            case LEFT, FULL -> addOuterJoin(type, leftKeys, rightKeys, join.getFilter(), joinConditions, left, right);
            case RIGHT -> addOuterJoin(LEFT, rightKeys, leftKeys, join.getFilter(), joinConditions, right, left);
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> throw new IllegalStateException("not an inner or outer join: " + type);
        }
        return left | right;
    }

    private void addOuterJoin(JoinType type, IntImmutableList leftKeys, IntImmutableList rightKeys, Optional<Expression> filter, List<Expression> conditions, long left, long right)
    {
        // A condition that may fail must not see the rows of nulls that another join adds
        boolean conditionMayFail = conditions.stream().anyMatch(this::mayFail);
        long predicateRelations = conditions.stream()
                .mapToLong(condition -> conditionMayFail ? left | right : relationsOf(condition))
                .reduce(0, (first, second) -> first | second);
        JoinRequirements requirements = conflictDetector.addJoin(
                type == FULL ? Kind.FULL : Kind.LEFT,
                left,
                right,
                predicateRelations,
                relations -> !conditionMayFail && outerJoinSimplifier.rejectsNulls(conditions, symbolsOf(relations)));
        nonInnerJoins.add(new OuterJoin(type, leftKeys, rightKeys, filter, filterSymbols(filter), requirements));
    }

    /**
     * Adds a join that only returns the left rows with a match, or only those without, or each left row with a mark.
     */
    private long collectDirectSemiJoin(JoinNode join, List<Expression> conditions)
    {
        List<Expression> joinConditions = joinConditions(join);
        long left = collect(join.getLeft(), join.getType() == LEFT_SEMI ? concat(conditions, joinConditions) : conditions);
        long right = addRelation(join.getRight());
        queryOrder.add(new JoinPair(left, right));

        // A condition that may fail must not see rows that another join would drop
        long predicateRelations = joinConditions.stream()
                .mapToLong(condition -> mayFail(condition) ? left | right : relationsOf(condition))
                .reduce(right, (first, second) -> first | second);
        JoinRequirements requirements = conflictDetector.addJoin(Kind.SEMI, left, right, predicateRelations, _ -> false);
        nonInnerJoins.add(new DirectSemiJoin(
                join.getType(),
                memo.symbols().ids(Lists.transform(join.getCriteria(), EquiJoinClause::getLeft)),
                memo.symbols().ids(Lists.transform(join.getCriteria(), EquiJoinClause::getRight)),
                join.getFilter(),
                filterSymbols(join.getFilter()),
                requirements));
        // As the match of a semi join, the symbols that mark the rows are known only once the join is done
        if (join.getType().isMark()) {
            for (Symbol symbol : join.getRightOutputSymbols()) {
                matchRelations.put(memo.symbols().id(symbol), requirements.relations());
            }
        }
        return left | right;
    }

    private List<Expression> joinConditions(JoinNode join)
    {
        return ImmutableList.<Expression>builder()
                .addAll(join.getCriteria().stream()
                        .map(clause -> equal(clause.getLeft(), clause.getRight()))
                        .iterator())
                .addAll(join.getFilter().map(IrUtils::extractConjuncts).orElse(ImmutableList.of()))
                .build();
    }

    private SymbolSet filterSymbols(Optional<Expression> filter)
    {
        return filter
                .map(memo.symbols()::referencedBy)
                .orElse(SymbolSet.empty());
    }

    private long collectSemiJoin(SemiJoinNode semiJoin, List<Expression> conditions)
    {
        // The match of a null is not true
        List<Expression> sourceConditions = conditions.contains(semiJoin.getSemiJoinOutput().toSymbolReference()) ?
                concat(conditions, ImmutableList.of(equal(semiJoin.getSourceJoinSymbol(), semiJoin.getFilteringSourceJoinSymbol()))) :
                conditions;
        long source = collect(semiJoin.getSource(), sourceConditions);
        long filteringSource = addRelation(semiJoin.getFilteringSource());
        queryOrder.add(new JoinPair(source, filteringSource));

        LogicalMarkIn operator = LogicalMarkIn.from(semiJoin, memo.symbols());
        JoinRequirements requirements = conflictDetector.addJoin(
                Kind.SEMI,
                source,
                filteringSource,
                relationsOf(semiJoin.getSourceJoinSymbol().toSymbolReference()) | filteringSource,
                _ -> false);
        nonInnerJoins.add(new MarkIn(operator, requirements));
        matchRelations.put(operator.match(), requirements.relations());
        return source | filteringSource;
    }

    /**
     * Adds the predicate of a filter or an inner join.
     *
     * @param inputRelations all relations below the filter or join
     */
    private void addPredicate(Expression predicate, long inputRelations)
    {
        for (Expression conjunct : extractConjuncts(predicate)) {
            SymbolSet symbols = memo.symbols().referencedBy(conjunct);
            long relations = conflictDetector.requiredByFilter(relationsOf(symbols));
            if (relations == 0 || mayFail(conjunct)) {
                relations = inputRelations;
            }
            conflictDetector.addFilter(relations);
            if (matchComparison(conjunct) instanceof Equal(Reference left, Reference right) && !left.equals(right) && !isMatch(left) && !isMatch(right)) {
                equalities = equalities.with(symbols);
            }
            else {
                predicates.add(new JoinPredicate(conjunct, symbols, relations));
            }
        }
    }

    private boolean isMatch(Reference reference)
    {
        return matchRelations.containsKey(memo.symbols().id(Symbol.from(reference)));
    }

    /**
     * Returns the relations that have to be joined to know the symbols of an expression.
     */
    private long relationsOf(Expression expression)
    {
        return relationsOf(memo.symbols().referencedBy(expression));
    }

    private long relationsOf(SymbolSet symbols)
    {
        long relations = 0;
        for (int relation = 0; relation < groups.size(); relation++) {
            if (symbols.intersects(memo.properties(groups.getInt(relation)).outputSymbols())) {
                relations |= 1L << relation;
            }
        }
        for (int symbol = symbols.next(0); symbol >= 0; symbol = symbols.next(symbol + 1)) {
            relations |= matchRelations.get(symbol);
        }
        return relations;
    }

    private List<Symbol> symbolsOf(long relations)
    {
        return memo.symbols().symbols(outputSymbols(relations));
    }

    private SymbolSet outputSymbols(long relations)
    {
        return IntStream.range(0, groups.size())
                .filter(relation -> (relations & (1L << relation)) != 0)
                .mapToObj(relation -> memo.properties(groups.getInt(relation)).outputSymbols())
                .reduce(SymbolSet.empty(), SymbolSet::union);
    }

    private boolean mayFail(Expression expression)
    {
        return !isUnsafePushdownAllowed(session) && IrExpressions.mayFail(plannerContext, getCharVarcharCoercion(session), expression);
    }

    /**
     * Returns the conjuncts that only need one relation, including equalities that follow from others:
     * {@code a.x = b.x AND a.y = b.x} means that {@code a.x = a.y}.
     * <p>
     * An equality that is known to hold can be left out if a join clause needs the same symbols. Otherwise,
     * it still has to drop the rows where both sides are null.
     */
    private List<Expression> relationConjuncts(int relation)
    {
        GroupProperties properties = memo.properties(groups.getInt(relation));
        ImmutableList.Builder<Expression> result = ImmutableList.builder();
        for (SymbolSet equal : equalities.classes()) {
            SymbolSet members = equal.intersect(properties.outputSymbols());
            boolean joined = !members.equals(equal);
            members.stream()
                    .skip(1)
                    .filter(symbol -> !joined || !properties.constraints().areEqual(members.first(), symbol))
                    .mapToObj(symbol -> equal(memo.symbols().symbol(members.first()), memo.symbols().symbol(symbol)))
                    .forEach(result::add);
        }
        predicates.stream()
                .filter(predicate -> predicate.relations() == 1L << relation)
                .map(JoinPredicate::expression)
                .forEach(result::add);
        return result.build();
    }

    private Expression equal(Symbol left, Symbol right)
    {
        return comparison(
                plannerContext.getMetadata(),
                getCharVarcharCoercion(session),
                EQUAL,
                left.toSymbolReference(),
                right.toSymbolReference());
    }

    private int filter(List<Expression> predicates, int group)
    {
        return predicates.isEmpty() ? group : memo.group(new LogicalFilter(combineConjuncts(predicates)), group);
    }

    private static List<Expression> concat(List<Expression> first, List<Expression> second)
    {
        return ImmutableList.<Expression>builder().addAll(first).addAll(second).build();
    }
}
