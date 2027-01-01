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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.StatsCalculator;
import io.trino.cost.StatsCalculator.Context;
import io.trino.cost.TableStatsProvider;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.GroupReference;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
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
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.RowEstimate;
import io.trino.sql.planner.v2.cascades.property.StatsConfidence;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import it.unimi.dsi.fastutil.ints.IntList;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.isIgnoreStatsCalculatorFailures;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.v2.cascades.DefaultSelectivity.containsLike;
import static io.trino.sql.planner.v2.cascades.DefaultSelectivity.defaultSelectivity;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.KEEPS_UNIQUE_KEYS;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ESTIMATED;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.EXACT;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.HEURISTIC_DEFAULT;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ROUGHLY_ESTIMATED;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.util.Objects.requireNonNull;

/**
 * Estimates the rows of a new group, from the operator that created it and the statistics of its
 * input groups.
 * <p>
 * The estimates come from the {@link StatsCalculator} that the rest of the planner uses. That one
 * gives up when it is missing a statistic, and then nothing above has an estimate either. This class
 * always has an answer, and marks it as {@link StatsConfidence#HEURISTIC_DEFAULT} when it had to
 * guess how much data there is.
 */
public final class GroupStatsEstimator
{
    private static final Logger log = Logger.get(GroupStatsEstimator.class);

    // Of the rows of one side of a join, how many have a match on the other side
    private static final double DEFAULT_MATCHED_FRACTION = 0.5;
    private static final double DEFAULT_TABLE_ROW_COUNT = 1_000_000;
    // The groups of several keys, as a fraction of the rows. The first is for keys with few combinations, the second for keys that
    // could have many more combinations than there are rows.
    private static final double MIN_CORRELATED_GROUPS = 0.1;
    private static final double MAX_CORRELATED_GROUPS = 0.5;
    private static final double MAX_ROW_COUNT = 1e18;
    private static final double MIN_GUESSED_SELECTIVITY = 1e-300;

    // Nodes made to ask for statistics never become part of a plan
    private static final PlanNodeId TEMPLATE_ID = new PlanNodeId("stats");

    private final CascadesMemo memo;
    private final SymbolTable symbols;
    private final PlanNodeTranslator translator;
    private final int driverCount;
    private final StatsCalculator statsCalculator;
    private final Context context;
    private final GroupCountEstimator groupCountEstimator = new GroupCountEstimator();

    /**
     * @param driverCount the number of drivers that run a distributed operator in the whole cluster
     */
    public GroupStatsEstimator(
            CascadesMemo memo,
            SymbolTable symbols,
            int driverCount,
            StatsCalculator statsCalculator,
            Session session,
            TableStatsProvider tableStatsProvider,
            RuntimeInfoProvider runtimeInfoProvider)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.symbols = requireNonNull(symbols, "symbols is null");
        this.translator = new PlanNodeTranslator(symbols, () -> TEMPLATE_ID);
        checkArgument(driverCount > 0, "driverCount must be positive");
        this.driverCount = driverCount;
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
        this.context = new Context(this::nodeStats, Lookup.from(reference -> Stream.of(groupNodes(reference))), session, tableStatsProvider, runtimeInfoProvider);
    }

    /**
     * @param stats statistics with a known row count
     * @param guessedSelectivity see {@link RowEstimate}
     */
    private record GroupStats(PlanNodeStatsEstimate stats, StatsConfidence confidence, double guessedSelectivity)
    {
        GroupStats
        {
            requireNonNull(stats, "stats is null");
            requireNonNull(confidence, "confidence is null");
            // Many guesses together can underflow
            guessedSelectivity = Math.max(guessedSelectivity, MIN_GUESSED_SELECTIVITY);
        }

        private GroupStats(PlanNodeStatsEstimate stats, StatsConfidence confidence)
        {
            this(stats, confidence, 1);
        }
    }

    /**
     * Estimates how many rows an operator produces.
     *
     * @param output what is true of these rows
     */
    public RowEstimate estimate(LogicalOperator operator, LogicalProperties output, int... inputGroups)
    {
        List<GroupProperties> inputs = inputProperties(inputGroups);
        PlanNode node = templateNode(operator, inputGroups);
        GroupStats estimate = switch (operator) {
            case LogicalTableScan(TableScanNode scan) -> {
                GroupStats table = estimateLeaf(node);
                groupCountEstimator.addTable(scan, table.stats());
                yield table;
            }
            case LogicalOpaqueLeaf _ -> estimateLeaf(node);
            case LogicalValues(ValuesNode values) -> new GroupStats(calculate(node).mapOutputRowCount(_ -> (double) values.getRowCount()), EXACT);
            case LogicalFilter _ -> estimateFilter((FilterNode) node, inputs.getFirst());
            case LogicalJoin join -> estimateJoin(join, node, inputs.get(0), inputs.get(1));
            case LogicalSpatialJoin _ -> estimateSpatialJoin(node, inputs.get(0), inputs.get(1));
            case LogicalAggregation aggregation -> estimateAggregation(aggregation, node, inputs.getFirst());
            case LogicalLimit(long count, boolean partial, _) when !partial -> estimateLimit(count, node, inputs.getFirst());
            case LogicalTopN topN when !topN.isPartial() -> estimateLimit(topN.count(), node, inputs.getFirst());
            case LogicalTopNRanking _ -> estimateTopNRanking((TopNRankingNode) node, inputs.getFirst());
            case LogicalGroupId _ -> estimateOther(node, inputs, HEURISTIC_DEFAULT);
            case LogicalOpaque opaque when !opaque.has(KEEPS_UNIQUE_KEYS) -> estimateOther(node, inputs, HEURISTIC_DEFAULT);
            case LogicalProject(Assignments assignments) -> {
                groupCountEstimator.addProjection(assignments);
                yield estimateOther(node, inputs, ESTIMATED);
            }
            case LogicalSecurityBarrier _, LogicalMarkIn _, LogicalTopN _, LogicalLimit _, LogicalDistinctLimit _, LogicalUnion _, LogicalOutput _, LogicalTableWriter _, LogicalOpaque _ -> estimateOther(node, inputs, ESTIMATED);
        };

        PlanNodeStatsEstimate stats = estimate.stats();
        List<Symbol> outputSymbols = symbols.symbols(output.outputSymbols());
        if (output.atMostOneRow()) {
            return RowEstimate.of(stats.mapOutputRowCount(rowCount -> Math.min(rowCount, 1)), EXACT, 1, outputSymbols);
        }
        return RowEstimate.of(stats.mapOutputRowCount(rowCount -> Math.min(rowCount, MAX_ROW_COUNT)), estimate.confidence(), estimate.guessedSelectivity(), outputSymbols);
    }

    /**
     * Returns the number of distinct values in the table that a symbol comes from, or empty if it does not come from a
     * table or there are no statistics.
     */
    public OptionalDouble tableDistinctValues(Symbol symbol)
    {
        return groupCountEstimator.tableDistinctValues(symbol);
    }

    private GroupStats estimateLeaf(PlanNode node)
    {
        PlanNodeStatsEstimate stats = calculate(node);
        if (stats.isOutputRowCountUnknown()) {
            return new GroupStats(stats.mapOutputRowCount(_ -> DEFAULT_TABLE_ROW_COUNT), HEURISTIC_DEFAULT);
        }
        return new GroupStats(stats, ESTIMATED);
    }

    /**
     * A guess at the selectivity of a predicate does not lower the confidence. The predicate can only
     * remove rows, so the row count of the input still bounds how wrong the estimate can be. The
     * guessed part is remembered to know this bound.
     * <p>
     * The estimate for a {@code LIKE} predicate is no better than a guess, but it is right often enough to be used
     * like any other. Only the confidence tells the difference, for decisions that are costly to get wrong.
     */
    private GroupStats estimateFilter(FilterNode node, GroupProperties input)
    {
        StatsConfidence confidence = input.confidence().leastConfident(filterConfidence(Optional.of(node.getPredicate())));
        PlanNodeStatsEstimate stats = calculate(node);
        // The calculator does not tell which conjuncts it knows nothing about when there are others that it can estimate
        List<Expression> conjuncts = extractConjuncts(node.getPredicate());
        if (conjuncts.size() == 1 && !stats.isOutputRowCountUnknown()) {
            return new GroupStats(stats, confidence, input.guessedSelectivity());
        }

        ImmutableList.Builder<Expression> knownConjuncts = ImmutableList.builder();
        double selectivity = 1;
        for (Expression conjunct : conjuncts) {
            if (calculate(new FilterNode(TEMPLATE_ID, node.getSource(), conjunct)).isOutputRowCountUnknown()) {
                selectivity *= defaultSelectivity(conjunct);
            }
            else {
                knownConjuncts.add(conjunct);
            }
        }
        List<Expression> known = knownConjuncts.build();
        if (known.isEmpty()) {
            stats = input.stats();
        }
        else if (known.size() < conjuncts.size()) {
            stats = calculate(new FilterNode(TEMPLATE_ID, node.getSource(), and(known)));
        }
        if (stats.isOutputRowCountUnknown()) {
            stats = input.stats();
        }
        double unknownSelectivity = selectivity;
        return new GroupStats(stats.mapOutputRowCount(rowCount -> rowCount * unknownSelectivity), confidence, input.guessedSelectivity() * unknownSelectivity);
    }

    private static StatsConfidence filterConfidence(Optional<Expression> predicate)
    {
        return predicate.isPresent() && containsLike(predicate.get()) ? ROUGHLY_ESTIMATED : ESTIMATED;
    }

    private GroupStats estimateJoin(LogicalJoin join, PlanNode node, GroupProperties left, GroupProperties right)
    {
        GroupStats estimate = estimateMatches(join, node, left, right);
        return switch (join.type()) {
            case INNER, FULL -> estimate;
            case LEFT -> matchesAtMostOneRow(join.rightKeys(), right) ? withGuessesOf(left, estimate) : estimate;
            case RIGHT -> matchesAtMostOneRow(join.leftKeys(), left) ? withGuessesOf(right, estimate) : estimate;
            case LEFT_SEMI, LEFT_ANTI -> boundByRowsOf(left, estimate);
            case RIGHT_SEMI, RIGHT_ANTI -> boundByRowsOf(right, estimate);
            // Every row of the input once
            case LEFT_MARK -> withGuessesOf(left, estimate);
            case RIGHT_MARK -> withGuessesOf(right, estimate);
        };
    }

    /**
     * Drops the guesses about the other input of an outer join that returns every row of an input exactly once. However
     * wrong they are, the number of rows stays the same.
     */
    private static GroupStats withGuessesOf(GroupProperties input, GroupStats estimate)
    {
        return new GroupStats(estimate.stats(), estimate.confidence(), input.guessedSelectivity());
    }

    private static boolean matchesAtMostOneRow(IntImmutableList keys, GroupProperties side)
    {
        return side.atMostOneRow() || side.constraints().isUnique(SymbolSet.copyOf(keys));
    }

    /**
     * Limits an estimate for some of the rows of an input to all of them. There cannot be more, no matter how little
     * is known about which ones are left.
     */
    private static GroupStats boundByRowsOf(GroupProperties input, GroupStats estimate)
    {
        double fraction = input.outputRowCount() == 0 ? 1 : Math.min(1, estimate.stats().getOutputRowCount() / input.outputRowCount());
        StatsConfidence matches = ESTIMATED.isMoreReliableThan(estimate.confidence()) ? ROUGHLY_ESTIMATED : ESTIMATED;
        return new GroupStats(
                estimate.stats(),
                matches.leastConfident(input.confidence()),
                Math.max(estimate.guessedSelectivity(), input.guessedSelectivity() * fraction));
    }

    private GroupStats estimateMatches(LogicalJoin join, PlanNode node, GroupProperties left, GroupProperties right)
    {
        double guessedSelectivity = left.guessedSelectivity() * right.guessedSelectivity();
        PlanNodeStatsEstimate stats = calculate(node);
        // The statistics of semi and anti joins ignore the filter
        if (!stats.isOutputRowCountUnknown() && (join.filter().isEmpty() || !join.type().isSemiOrAnti())) {
            return new GroupStats(stats, filterConfidence(join.filter()).leastConfident(left.confidence()).leastConfident(right.confidence()), guessedSelectivity);
        }
        if (join.filter().isPresent()) {
            LogicalJoin joinWithoutFilter = join.withoutFilter();
            GroupStats withoutFilter = estimateMatches(joinWithoutFilter, translator.toPlanNode(joinWithoutFilter, node.getSources()), left, right);
            double selectivity = extractConjuncts(join.filter().get()).stream()
                    .mapToDouble(DefaultSelectivity::defaultSelectivity)
                    .reduce(1, (first, second) -> first * second);
            double rowCountWithoutFilter = withoutFilter.stats().getOutputRowCount();
            double rowCount = switch (join.type()) {
                case INNER, LEFT_SEMI, RIGHT_SEMI -> rowCountWithoutFilter * selectivity;
                // An outer join keeps the rows that do not match
                case LEFT, LEFT_MARK -> Math.max(rowCountWithoutFilter * selectivity, left.outputRowCount());
                case RIGHT, RIGHT_MARK -> Math.max(rowCountWithoutFilter * selectivity, right.outputRowCount());
                case FULL -> Math.max(rowCountWithoutFilter * selectivity, Math.max(left.outputRowCount(), right.outputRowCount()));
                case LEFT_ANTI -> rowsWithoutMatch(left, rowCountWithoutFilter, selectivity);
                case RIGHT_ANTI -> rowsWithoutMatch(right, rowCountWithoutFilter, selectivity);
            };
            return new GroupStats(
                    withoutFilter.stats().mapOutputRowCount(_ -> rowCount),
                    filterConfidence(join.filter()).leastConfident(withoutFilter.confidence()),
                    withoutFilter.guessedSelectivity() * (rowCountWithoutFilter == 0 ? 1 : Math.min(1, rowCount / rowCountWithoutFilter)));
        }
        return switch (join.type()) {
            // Most joins look up a row for each foreign key, so they keep the size of the larger input
            case INNER, LEFT, RIGHT, FULL -> guessSizeOfLargerInput(left, right);
            case LEFT_SEMI, LEFT_ANTI -> guessMatches(left);
            case RIGHT_SEMI, RIGHT_ANTI -> guessMatches(right);
            case LEFT_MARK -> new GroupStats(left.stats(), HEURISTIC_DEFAULT, left.guessedSelectivity());
            case RIGHT_MARK -> new GroupStats(right.stats(), HEURISTIC_DEFAULT, right.guessedSelectivity());
        };
    }

    /**
     * A filter leaves more rows of an input without a match, which are the rows that an anti join returns.
     */
    private static double rowsWithoutMatch(GroupProperties input, double rowCountWithoutFilter, double selectivity)
    {
        double matches = Math.max(0, input.outputRowCount() - rowCountWithoutFilter);
        return rowCountWithoutFilter + matches * (1 - selectivity);
    }

    private GroupStats estimateSpatialJoin(PlanNode node, GroupProperties left, GroupProperties right)
    {
        PlanNodeStatsEstimate stats = calculate(node);
        if (stats.isOutputRowCountUnknown()) {
            return guessSizeOfLargerInput(left, right);
        }
        return new GroupStats(stats, ESTIMATED.leastConfident(left.confidence()).leastConfident(right.confidence()), left.guessedSelectivity() * right.guessedSelectivity());
    }

    private static GroupStats guessSizeOfLargerInput(GroupProperties left, GroupProperties right)
    {
        PlanNodeStatsEstimate guess = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(Math.max(left.outputRowCount(), right.outputRowCount()))
                .addSymbolStatistics(left.stats().getSymbolStatistics())
                .addSymbolStatistics(right.stats().getSymbolStatistics())
                .build();
        return new GroupStats(guess, HEURISTIC_DEFAULT, left.guessedSelectivity() * right.guessedSelectivity());
    }

    /**
     * Estimates how many rows of an input have a match, or have none, when nothing is known about the join.
     */
    private static GroupStats guessMatches(GroupProperties input)
    {
        return new GroupStats(
                input.stats().mapOutputRowCount(rowCount -> rowCount * DEFAULT_MATCHED_FRACTION),
                HEURISTIC_DEFAULT,
                input.guessedSelectivity() * DEFAULT_MATCHED_FRACTION);
    }

    private GroupStats estimateAggregation(LogicalAggregation aggregation, PlanNode node, GroupProperties input)
    {
        StatsConfidence confidence = input.confidence().leastConfident(ESTIMATED);
        ImmutableMap.Builder<Symbol, Double> keys = ImmutableMap.builder();
        double mostDistinctValues = 1;
        boolean guessed = false;
        for (int key : aggregation.groupingKeys()) {
            double distinctValues = input.stats().getSymbolStatistics(symbols.symbol(key)).getDistinctValuesCount();
            if (aggregation.groupId().equals(OptionalInt.of(key))) {
                distinctValues = aggregation.groupingSetCount();
            }
            else if (Double.isNaN(distinctValues)) {
                distinctValues = Math.sqrt(input.outputRowCount());
                guessed = true;
            }
            distinctValues = Math.max(1, distinctValues);
            keys.put(symbols.symbol(key), distinctValues);
            mostDistinctValues = Math.max(mostDistinctValues, distinctValues);
        }
        // The product of many keys can be infinite
        double independentGroups = Math.min(groupCountEstimator.groupCount(keys.buildOrThrow()), MAX_ROW_COUNT);
        // There are at least as many groups as one of the keys has values, so this does not change the statistics of a single key
        double maxGroups = Math.max(mostDistinctValues, correlatedGroupCount(input.outputRowCount(), independentGroups));
        if (input.constraints().isUnique(SymbolSet.copyOf(aggregation.groupingKeys()))) {
            maxGroups = input.outputRowCount();
        }

        if (!aggregation.isComplete()) {
            // Each driver returns its own copy of every group
            double rowCount = Math.min(independentGroups * driverCount, input.outputRowCount());
            if (aggregation.step() == PARTIAL) {
                // The rows of a group tend to be next to each other, such as the items of an order or the sales of a day, so with many
                // groups, hardly any is in several drivers. An intermediate step gets rows that are already combined with those next to
                // them.
                rowCount = Math.min(rowCount, maxGroups);
            }
            double partialRowCount = rowCount;
            return new GroupStats(input.stats().mapOutputRowCount(_ -> partialRowCount), confidence, input.guessedSelectivity());
        }

        PlanNodeStatsEstimate stats = calculate(node);
        if (stats.isOutputRowCountUnknown()) {
            stats = input.stats();
        }
        double knownRowCount = Math.min(stats.getOutputRowCount(), independentGroups);
        double rowCount = Math.min(knownRowCount, maxGroups);
        // If the number of groups is a guess, there can be as many as rows
        double maxRowCount = guessed ? input.outputRowCount() : knownRowCount;
        return new GroupStats(
                stats.mapOutputRowCount(_ -> rowCount),
                confidence,
                input.guessedSelectivity() * (maxRowCount == 0 ? 1 : rowCount / maxRowCount));
    }

    /**
     * Returns how many groups several keys are expected to have at most, because they are rarely independent of each other.
     * <p>
     * The product of the distinct values assumes that the keys are independent. With a few keys, that is soon more than there are
     * rows, as if every row was a group of its own. But the city and the country of a customer say a lot about each other,
     * and statistics about single columns do not tell how much. Other optimizers limit the groups for the same reason: PostgreSQL
     * expects several columns of a table to have at most a tenth as many groups as there are rows.
     * <p>
     * This starts at the same tenth, and goes up to half of the rows the more combinations there could be, which is in the middle
     * between hardly any groups and nothing but groups of a single row. Several grouping sets multiply both the rows and
     * the groups, so the fraction stays the same.
     * <p>
     * This is only a guess, so it does not make the result small enough to be copied to every task.
     */
    private static double correlatedGroupCount(double rowCount, double independentGroups)
    {
        double saturation = independentGroups / (independentGroups + rowCount);
        return rowCount * (MIN_CORRELATED_GROUPS + (MAX_CORRELATED_GROUPS - MIN_CORRELATED_GROUPS) * saturation);
    }

    private GroupStats estimateLimit(long count, PlanNode node, GroupProperties input)
    {
        if (count <= input.outputRowCount()) {
            // There cannot be more rows than this, even if the size of the input is only a guess
            return new GroupStats(input.stats().mapOutputRowCount(_ -> (double) count), ESTIMATED);
        }
        GroupStats stats = estimateOther(node, ImmutableList.of(input), ESTIMATED);
        return new GroupStats(stats.stats(), stats.confidence(), Math.max(stats.guessedSelectivity(), input.outputRowCount() / count));
    }

    private GroupStats estimateTopNRanking(TopNRankingNode ranking, GroupProperties input)
    {
        GroupStats estimate = estimateOther(ranking, ImmutableList.of(input), ESTIMATED);
        Map<Symbol, Double> distinctValues = new HashMap<>();
        for (Symbol symbol : ranking.getPartitionBy()) {
            double values = input.stats().getSymbolStatistics(symbol).getDistinctValuesCount();
            if (Double.isNaN(values)) {
                // Every row can have another value, but there are still not more combinations than the table has rows
                values = POSITIVE_INFINITY;
            }
            distinctValues.put(symbol, Math.max(1, values));
        }
        double rowCount = ranking.getMaxRankingPerPartition() * groupCountEstimator.groupCount(distinctValues);
        if (ranking.isPartial()) {
            rowCount *= driverCount;
        }
        // Several rows can have the same rank, but usually few of them do
        if (rowCount < estimate.stats().getOutputRowCount()) {
            double maxRowCount = rowCount;
            return new GroupStats(estimate.stats().mapOutputRowCount(_ -> maxRowCount), estimate.confidence(), estimate.guessedSelectivity());
        }
        return estimate;
    }

    private GroupStats estimateOther(PlanNode node, List<GroupProperties> inputs, StatsConfidence confidenceWithoutStats)
    {
        StatsConfidence confidence = inputs.stream()
                .map(GroupProperties::confidence)
                .reduce(ESTIMATED, StatsConfidence::leastConfident);
        double guessedSelectivity = inputs.stream()
                .mapToDouble(GroupProperties::guessedSelectivity)
                .min()
                .orElse(1);
        PlanNodeStatsEstimate stats = calculate(node);
        if (stats.isOutputRowCountUnknown()) {
            return new GroupStats(inputs.getFirst().stats(), confidence.leastConfident(confidenceWithoutStats), guessedSelectivity);
        }
        return new GroupStats(stats, confidence, guessedSelectivity);
    }

    private PlanNodeStatsEstimate calculate(PlanNode node)
    {
        try {
            return statsCalculator.calculateStats(node, context);
        }
        catch (RuntimeException e) {
            if (isIgnoreStatsCalculatorFailures(context.session())) {
                log.warn(e, "Error occurred when computing stats for query %s", context.session().getQueryId());
                return PlanNodeStatsEstimate.unknown();
            }
            throw e;
        }
    }

    private PlanNodeStatsEstimate nodeStats(PlanNode node)
    {
        if (node instanceof GroupReference reference) {
            return memo.group(reference.getGroupId()).properties().stats();
        }
        return calculate(node);
    }

    /**
     * Lets rules of the {@link StatsCalculator} that match several nodes look at the inputs of a node.
     */
    private PlanNode groupNodes(GroupReference reference)
    {
        IntList expressions = memo.group(reference.getGroupId()).logicalExpressions();
        if (expressions.isEmpty()) {
            // Another part of the query computes the rows
            return reference;
        }
        GroupExpression expression = memo.expression(expressions.getInt(0));
        return switch (expression.operator()) {
            // The calculator would assume that a predicate on the result of an aggregation keeps almost all groups
            case LogicalAggregation _ -> reference;
            case LogicalOperator operator -> templateNode(operator, expression.inputGroups().toIntArray());
            case PhysicalOperator operator -> throw new IllegalStateException("not a logical expression: " + operator);
        };
    }

    private PlanNode templateNode(LogicalOperator operator, int... inputGroups)
    {
        List<PlanNode> inputs = IntStream.of(inputGroups)
                .mapToObj(group -> new GroupReference(TEMPLATE_ID, group, symbols.symbols(memo.group(group).properties().outputSymbols())))
                .collect(toImmutableList());
        return translator.toPlanNode(operator, inputs);
    }

    private List<GroupProperties> inputProperties(int[] inputGroups)
    {
        return IntStream.of(inputGroups)
                .mapToObj(group -> memo.group(group).properties())
                .collect(toImmutableList());
    }
}
