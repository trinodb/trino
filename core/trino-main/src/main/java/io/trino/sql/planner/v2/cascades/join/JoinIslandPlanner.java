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
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.v2.cascades.MemoBuilder;
import io.trino.sql.planner.v2.cascades.cost.CascadesCostModel;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.join.JoinHypergraph.Hyperedge;
import io.trino.sql.planner.v2.cascades.join.NonInnerJoin.DirectSemiJoin;
import io.trino.sql.planner.v2.cascades.join.NonInnerJoin.MarkIn;
import io.trino.sql.planner.v2.cascades.join.NonInnerJoin.OuterJoin;
import io.trino.sql.planner.v2.cascades.join.ReductionFinder.Reduction;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import it.unimi.dsi.fastutil.longs.Long2IntMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.MoreCollectors.toOptional;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.v2.cascades.join.DPhyp.findJoinPairs;
import static io.trino.sql.planner.v2.cascades.join.ReductionFinder.findReductions;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.intersects;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.isSubset;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.relationsWithAny;
import static java.util.Comparator.comparingDouble;
import static java.util.Comparator.comparingInt;
import static java.util.Comparator.naturalOrder;
import static java.util.Objects.requireNonNull;

/**
 * Adds the possible join orders of a {@link JoinIsland} to the memo.
 * <p>
 * Reordering joins with rules like associativity would find the same orders again and again. Here,
 * {@link DPhyp} lists each join once, and the memo gets one group for each set of relations. How to
 * run the joins is still up to the search.
 * <p>
 * For the search, each of these joins is a lot of work. If a {@link JoinOrderFilter} finds that a join is only part of
 * expensive join orders, it is left out.
 * <p>
 * A {@link ReductionFinder} may find relations that a small part of the island can filter before any join. The same
 * join orders are then added for the filtered relations as well.
 * <p>
 * An island with too many join orders is joined greedily instead, always taking the join that
 * leaves the fewest rows. The same is done when time runs out, and for relations that no predicate
 * connects, where a cross product cannot be avoided. If outer joins leave no way to continue, the joins
 * run in the order of the query.
 * <p>
 * The number of rows of a join is only known once it has a group, so the memo also gets the joins that this compares and
 * then does not use. They are removed at the end, as others look at all groups of the memo.
 */
final class JoinIslandPlanner
{
    // The most joins to make a rough estimate for
    private static final int MAX_JOIN_PAIRS = 10_000;
    // The most joins to leave to the search for each connected part of the island, apart from those that cost the same
    private static final int MAX_PROMISING_JOIN_PAIRS = 1000;
    // How far the rough estimate can be off. Without table statistics, the best join order can be above 1.5.
    private static final double MAX_ROUGH_COST_RATIO = 2;
    // How much the joins may cost after filtering relations first, compared to joining all rows. A smaller gain is not worth more stages.
    private static final double MAX_REDUCED_COST_RATIO = 0.95;

    private final MemoBuilder memo;
    private final JoinIsland island;
    private final CascadesSettings settings;
    private final CascadesCostModel costModel;
    private final KeyReader keyReader;
    private final BooleanSupplier timeout;
    // The symbols of each relation, by its number
    private final List<SymbolSet> relationSymbols;
    // The group of every set of relations that can be joined
    private final Long2IntMap groups = new Long2IntOpenHashMap();

    /**
     * Reads some relations of a {@link JoinIsland} a second time.
     */
    @FunctionalInterface
    interface KeyReader
    {
        /**
         * Returns a new group with the distinct values of a symbol in the inner join of the given relations. The group has only
         * this symbol, under another name.
         */
        int readDistinctKeys(long relations, int key);
    }

    private JoinIslandPlanner(MemoBuilder memo, JoinIsland island, CascadesSettings settings, CascadesCostModel costModel, KeyReader keyReader, BooleanSupplier timeout)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.island = requireNonNull(island, "island is null");
        this.settings = requireNonNull(settings, "settings is null");
        this.costModel = requireNonNull(costModel, "costModel is null");
        this.keyReader = requireNonNull(keyReader, "keyReader is null");
        this.timeout = requireNonNull(timeout, "timeout is null");
        this.relationSymbols = island.groups().intStream()
                .mapToObj(group -> memo.properties(group).outputSymbols())
                .collect(toImmutableList());
        groups.defaultReturnValue(-1);
    }

    /**
     * Returns the group that has the rows of the whole island.
     *
     * @param timeout returns whether to stop looking for more join orders
     */
    static int plan(JoinIsland island, MemoBuilder memo, CascadesSettings settings, CascadesCostModel costModel, KeyReader keyReader, BooleanSupplier timeout)
    {
        return new JoinIslandPlanner(memo, island, settings, costModel, keyReader, timeout).plan();
    }

    private int plan()
    {
        int groupsBefore = memo.memo().groupCount();
        for (int relation = 0; relation < island.groups().size(); relation++) {
            groups.put(1L << relation, island.groups().getInt(relation));
        }
        JoinHypergraph graph = joinGraph();
        findJoinPairs(graph, MAX_JOIN_PAIRS).ifPresent(pairs -> {
            Set<JoinPair> firstJoins = addFirstJoins(pairs);
            if (firstJoins.size() == pairs.size() || timeout.getAsBoolean()) {
                return;
            }
            addPromisingJoins(pairs, firstJoins);
            addReducedJoins(pairs);
        });
        long allRelations = (1L << island.groups().size()) - 1;
        if (!groups.containsKey(allRelations)) {
            joinGreedily(graph);
            island.queryOrder().stream()
                    .filter(pair -> !groups.containsKey(pair.relations()))
                    .forEach(this::addJoin);
        }
        int root = groups.get(allRelations);
        memo.memo().removeUnusedGroups(groupsBefore, root);
        return root;
    }

    /**
     * Adds a join for each set of relations that has none, which is needed to estimate the number of rows.
     */
    private Set<JoinPair> addFirstJoins(List<JoinPair> pairs)
    {
        Set<JoinPair> firstJoins = new HashSet<>();
        for (JoinPair pair : pairs) {
            if (timeout.getAsBoolean()) {
                break;
            }
            if (!groups.containsKey(pair.relations())) {
                addJoin(pair);
                firstJoins.add(pair);
            }
        }
        return firstJoins;
    }

    private void addPromisingJoins(List<JoinPair> pairs, Set<JoinPair> firstJoins)
    {
        // Whether a large broadcast pays off is up to the search. Counting on it here would add join orders that only it makes promising,
        // and more join orders for the same rows lower the estimates of what dynamic filters save in all of them.
        JoinOrderFilter orders = new JoinOrderFilter(pairs, pair -> roughCost(pair, false));
        for (JoinPair pair : orders.promisingJoins(MAX_ROUGH_COST_RATIO, MAX_PROMISING_JOIN_PAIRS)) {
            if (timeout.getAsBoolean()) {
                return;
            }
            if (!firstJoins.contains(pair)) {
                addJoin(pair);
            }
        }
    }

    /**
     * Adds the join orders in which some relations are filtered first. As long as the relations that a filter comes from are
     * not joined yet, there are fewer rows than without the filter, so these joins need groups of their own. After that, the
     * filter makes no difference, and the joins are other ways to get the same rows.
     */
    private void addReducedJoins(List<JoinPair> pairs)
    {
        if (timeout.getAsBoolean()) {
            return;
        }
        List<Reduction> reductions = findReductions(island, memo, relationSymbols, groups);
        if (reductions.isEmpty()) {
            return;
        }
        JoinIslandPlanner reduced = new JoinIslandPlanner(memo, island, settings, costModel, keyReader, timeout);
        for (Long2IntMap.Entry group : groups.long2IntEntrySet()) {
            long relations = group.getLongKey();
            if (reductions.stream().allMatch(reduction -> !intersects(reduction.relation(), relations) || isSubset(reduction.source(), relations))) {
                reduced.groups.put(relations, group.getIntValue());
            }
        }
        double cost = 0;
        for (Reduction reduction : reductions) {
            int relation = groups.get(reduction.relation());
            int keys = keyReader.readDistinctKeys(reduction.source(), reduction.sourceKey());
            LogicalJoin join = reducingJoin(reduction, keys);
            int result = memo.group(join, relation, keys);
            reduced.groups.put(reduction.relation(), result);
            cost += costModel.roughJoinCost(join, memo.properties(relation), memo.properties(keys), memo.properties(result), true, settings);
        }
        Set<JoinPair> firstJoins = reduced.addFirstJoins(pairs);
        if (timeout.getAsBoolean()) {
            return;
        }
        if (cost + reduced.cheapestOrderCost(pairs) <= cheapestOrderCost(pairs) * MAX_REDUCED_COST_RATIO) {
            reduced.addPromisingJoins(pairs, firstJoins);
        }
    }

    /**
     * Returns the rough cost of the cheapest join order. This counts on large broadcasts. Without them, the exchange of a very large
     * relation can hide what a filter saves in all other joins, even if the search then finds a plan without that exchange.
     */
    private double cheapestOrderCost(List<JoinPair> pairs)
    {
        return new JoinOrderFilter(pairs, pair -> roughCost(pair, true)).cheapestOrderCost();
    }

    private LogicalJoin reducingJoin(Reduction reduction, int keys)
    {
        // Where the engine has semi joins, a rule turns this into one
        return new LogicalJoin(
                INNER,
                IntImmutableList.of(reduction.key()),
                IntImmutableList.of(memo.properties(keys).outputSymbols().first()),
                Optional.empty(),
                memo.properties(groups.get(reduction.relation())).outputSymbols(),
                false);
    }

    private double roughCost(JoinPair pair, boolean largeBroadcasts)
    {
        GroupProperties output = properties(pair.relations());
        List<JoinPredicate> predicates = predicates(pair);
        Optional<NonInnerJoin> nonInnerJoin = nonInnerJoin(pair);
        if (nonInnerJoin.isEmpty()) {
            return roughCost(innerJoin(pair, predicates, output.outputSymbols()), pair, output, largeBroadcasts);
        }

        JoinPair inputs = inputOrder(nonInnerJoin.get(), pair);
        LogicalOperator operator = joinOperator(nonInnerJoin.get(), joinSymbols(nonInnerJoin.get(), inputs, predicates, output.outputSymbols()));
        LogicalJoin join = switch (nonInnerJoin.get()) {
            case OuterJoin _, DirectSemiJoin _ -> (LogicalJoin) operator;
            // The search cannot swap the inputs of this one, so it can be more expensive
            case MarkIn(LogicalMarkIn(int sourceKey, int filteringSourceKey, _), _) -> new LogicalJoin(LEFT_SEMI, IntImmutableList.of(sourceKey), IntImmutableList.of(filteringSourceKey), Optional.empty(), output.outputSymbols(), false);
        };
        if (predicates.isEmpty()) {
            return roughCost(join, inputs, output, largeBroadcasts);
        }
        // The join also returns the rows that the filter above it drops
        GroupProperties joined = memo.deriveProperties(operator, groups.get(inputs.left()), groups.get(inputs.right()));
        return roughCost(join, inputs, joined, largeBroadcasts) + costModel.roughFilterCost(joined);
    }

    private double roughCost(LogicalJoin join, JoinPair inputs, GroupProperties output, boolean largeBroadcasts)
    {
        return costModel.roughJoinCost(join, properties(inputs.left()), properties(inputs.right()), output, largeBroadcasts, settings);
    }

    private GroupProperties properties(long relations)
    {
        return memo.properties(groups.get(relations));
    }

    private JoinHypergraph joinGraph()
    {
        ImmutableList.Builder<Hyperedge> edges = ImmutableList.builder();
        for (SymbolSet equal : island.equalities().classes()) {
            long relations = relationsWithAny(relationSymbols, equal);
            for (long remaining = relations; remaining != 0; remaining &= remaining - 1) {
                long left = Long.lowestOneBit(remaining);
                for (long others = remaining & ~left; others != 0; others &= others - 1) {
                    edges.add(new Hyperedge(left, Long.lowestOneBit(others)));
                }
            }
        }
        for (JoinPredicate predicate : island.predicates()) {
            if (matchComparison(predicate.expression()) instanceof Comparison comparison) {
                long left = relationsWithAny(relationSymbols, memo.symbols().referencedBy(comparison.left()));
                long right = relationsWithAny(relationSymbols, memo.symbols().referencedBy(comparison.right()));
                if (left != 0 && right != 0 && !intersects(left, right) && (left | right) == predicate.relations()) {
                    edges.add(new Hyperedge(left, right));
                }
            }
        }
        List<JoinRequirements> nonInnerJoins = island.nonInnerJoins().stream()
                .map(NonInnerJoin::requirements)
                .collect(toImmutableList());
        nonInnerJoins.forEach(join -> edges.add(new Hyperedge(join.left(), join.right())));
        return new JoinHypergraph(island.groups().size(), edges.build().stream().distinct().collect(toImmutableList()), nonInnerJoins);
    }

    /**
     * Joins what has not been joined yet, starting from the largest sets of relations that have been.
     */
    private void joinGreedily(JoinHypergraph graph)
    {
        List<Long> parts = new ArrayList<>();
        long covered = 0;
        List<Long> largestFirst = groups.keySet().longStream()
                .boxed()
                .sorted(comparingInt((Long set) -> Long.bitCount(set)).reversed().thenComparing(naturalOrder()))
                .collect(toImmutableList());
        for (long relations : largestFirst) {
            if (!intersects(relations, covered)) {
                parts.add(relations);
                covered |= relations;
            }
        }
        for (Optional<JoinPair> cheapest = cheapestJoin(parts, graph); cheapest.isPresent(); cheapest = cheapestJoin(parts, graph)) {
            JoinPair pair = cheapest.get();
            addJoin(pair);
            parts.remove(pair.left());
            parts.remove(pair.right());
            parts.add(pair.relations());
        }
    }

    private Optional<JoinPair> cheapestJoin(List<Long> parts, JoinHypergraph graph)
    {
        List<JoinPair> candidates = IntStream.range(0, parts.size())
                .boxed()
                .flatMap(left -> parts.subList(left + 1, parts.size()).stream().map(right -> new JoinPair(parts.get(left), right)))
                .collect(toImmutableList());
        List<JoinPair> connected = candidates.stream()
                .filter(graph::canJoin)
                .collect(toImmutableList());
        return (connected.isEmpty() ? candidates.stream().filter(graph::canCrossJoin) : connected.stream())
                .min(comparingDouble(this::rowCount));
    }

    private double rowCount(JoinPair pair)
    {
        // Pairs that are not picked keep their group for now, so that the next rounds do not estimate them again
        if (!groups.containsKey(pair.relations())) {
            addJoin(pair);
        }
        return properties(pair.relations()).outputRowCount();
    }

    /**
     * Adds a join to the group of its relations, which is created if this is the first one.
     */
    private void addJoin(JoinPair pair)
    {
        List<JoinPredicate> predicates = predicates(pair);
        nonInnerJoin(pair).ifPresentOrElse(
                join -> addNonInnerJoin(join, inputOrder(join, pair), predicates),
                () -> add(pair.relations(), innerJoin(pair, predicates, neededSymbols(pair.relations())), groups.get(pair.left()), groups.get(pair.right())));
    }

    /**
     * Returns the predicates that can be evaluated on the result of a join, but not on any of its inputs.
     */
    private List<JoinPredicate> predicates(JoinPair pair)
    {
        return island.predicates().stream()
                .filter(predicate -> isSubset(predicate.relations(), pair.relations()))
                .filter(predicate -> !isSubset(predicate.relations(), pair.left()) && !isSubset(predicate.relations(), pair.right()))
                .collect(toImmutableList());
    }

    private Optional<NonInnerJoin> nonInnerJoin(JoinPair pair)
    {
        return island.nonInnerJoins().stream()
                .filter(join -> join.requirements().isFirstMetBy(pair))
                .collect(toOptional());
    }

    /**
     * Returns the pair with the sides that the join needs.
     */
    private static JoinPair inputOrder(NonInnerJoin join, JoinPair pair)
    {
        return join.requirements().allows(pair) ? pair : pair.flip();
    }

    private LogicalJoin innerJoin(JoinPair pair, List<JoinPredicate> predicates, SymbolSet outputSymbols)
    {
        SymbolSet leftSymbols = symbolsOf(pair.left());
        SymbolSet rightSymbols = symbolsOf(pair.right());
        IntArrayList leftKeys = new IntArrayList();
        IntArrayList rightKeys = new IntArrayList();
        for (SymbolSet equal : island.equalities().classes()) {
            if (equal.intersects(leftSymbols) && equal.intersects(rightSymbols)) {
                // All members on the same side are equal already, so one clause is enough
                leftKeys.add(equal.intersect(leftSymbols).first());
                rightKeys.add(equal.intersect(rightSymbols).first());
            }
        }
        return new LogicalJoin(
                INNER,
                new IntImmutableList(leftKeys),
                new IntImmutableList(rightKeys),
                predicates.isEmpty() ? Optional.empty() : Optional.of(conjunction(predicates)),
                outputSymbols,
                false);
    }

    /**
     * Adds an outer join or semi join. The predicates belong to filters above it, so they are not part of
     * the join condition.
     */
    private void addNonInnerJoin(NonInnerJoin nonInnerJoin, JoinPair pair, List<JoinPredicate> predicates)
    {
        SymbolSet leftSymbols = symbolsOf(pair.left());
        SymbolSet rightSymbols = symbolsOf(pair.right());
        checkState(
                island.equalities().classes().stream().noneMatch(equal -> equal.intersects(leftSymbols) && equal.intersects(rightSymbols)),
                "Clause of an inner join is not evaluated: %s",
                pair);

        SymbolSet neededSymbols = neededSymbols(pair.relations());
        SymbolSet joinSymbols = joinSymbols(nonInnerJoin, pair, predicates, neededSymbols);
        LogicalOperator operator = joinOperator(nonInnerJoin, joinSymbols);
        int[] inputs = {groups.get(pair.left()), groups.get(pair.right())};
        if (!predicates.isEmpty()) {
            inputs = new int[] {memo.group(operator, inputs)};
            operator = new LogicalFilter(conjunction(predicates));
        }
        if (!joinSymbols.equals(neededSymbols)) {
            inputs = new int[] {memo.group(operator, inputs)};
            operator = new LogicalProject(Assignments.identity(memo.symbols().symbols(neededSymbols)));
        }
        add(pair.relations(), operator, inputs);
    }

    /**
     * Returns the symbols of an outer join or semi join, before the filters above it.
     */
    private SymbolSet joinSymbols(NonInnerJoin nonInnerJoin, JoinPair pair, List<JoinPredicate> predicates, SymbolSet neededSymbols)
    {
        return switch (nonInnerJoin) {
            case OuterJoin _, DirectSemiJoin _ -> predicates.stream()
                    .map(JoinPredicate::symbols)
                    .reduce(neededSymbols, SymbolSet::union);
            // This returns everything that it reads from the left side
            case MarkIn markIn -> properties(pair.left()).outputSymbols().union(SymbolSet.of(markIn.operator().match()));
        };
    }

    private static LogicalOperator joinOperator(NonInnerJoin nonInnerJoin, SymbolSet joinSymbols)
    {
        return switch (nonInnerJoin) {
            case OuterJoin join -> new LogicalJoin(join.type(), join.leftKeys(), join.rightKeys(), join.filter(), joinSymbols, false);
            case DirectSemiJoin join -> new LogicalJoin(join.type(), join.leftKeys(), join.rightKeys(), join.filter(), joinSymbols, false);
            case MarkIn markIn -> markIn.operator();
        };
    }

    private void add(long relations, LogicalOperator operator, int... inputs)
    {
        int group = groups.get(relations);
        if (group < 0) {
            groups.put(relations, memo.group(operator, inputs));
        }
        else {
            memo.addAlternative(operator, group, inputs);
        }
    }

    private static Expression conjunction(List<JoinPredicate> predicates)
    {
        return combineConjuncts(predicates.stream()
                .map(JoinPredicate::expression)
                .collect(toImmutableList()));
    }

    /**
     * Returns all symbols that a set of joined relations could provide. A semi join does not return the symbols
     * of its right side, but a mark join does.
     */
    private SymbolSet symbolsOf(long relations)
    {
        SymbolSet symbols = relationSymbols(relations);
        for (NonInnerJoin nonInnerJoin : island.nonInnerJoins()) {
            JoinRequirements requirements = nonInnerJoin.requirements();
            if (isSubset(requirements.relations(), relations)) {
                symbols = switch (nonInnerJoin) {
                    case OuterJoin _ -> symbols;
                    case DirectSemiJoin join when join.type().isMark() -> symbols;
                    case DirectSemiJoin _ -> symbols.subtract(relationSymbols(requirements.right()));
                    case MarkIn(LogicalMarkIn operator, _) -> symbols.subtract(relationSymbols(requirements.right())).union(SymbolSet.of(operator.match()));
                };
            }
        }
        return symbols;
    }

    private SymbolSet relationSymbols(long relations)
    {
        SymbolSet symbols = SymbolSet.empty();
        for (long remaining = relations; remaining != 0; remaining &= remaining - 1) {
            symbols = symbols.union(relationSymbols.get(Long.numberOfTrailingZeros(remaining)));
        }
        return symbols;
    }

    /**
     * Returns which symbols of a set of joined relations are still needed: by the consumer of the
     * island, by predicates and joins that need more relations, and as a key of a later join.
     */
    private SymbolSet neededSymbols(long relations)
    {
        SymbolSet symbols = symbolsOf(relations);
        SymbolSet needed = island.outputSymbols();
        for (JoinPredicate predicate : island.predicates()) {
            if (!isSubset(predicate.relations(), relations)) {
                needed = needed.union(predicate.symbols());
            }
        }
        for (NonInnerJoin join : island.nonInnerJoins()) {
            if (!isSubset(join.requirements().relations(), relations)) {
                needed = needed.union(join.symbols());
            }
        }
        for (SymbolSet equal : island.equalities().classes()) {
            SymbolSet members = equal.intersect(symbols);
            if (!members.isEmpty() && relationsWithAny(relationSymbols, equal.subtract(symbols)) != 0) {
                needed = needed.union(SymbolSet.of(members.first()));
            }
        }
        return needed.intersect(symbols);
    }
}
