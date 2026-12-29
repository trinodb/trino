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
package io.trino.cost;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.DecimalType;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static io.trino.SystemSessionProperties.JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR;
import static io.trino.cost.FilterStatsCalculator.UNKNOWN_FILTER_COEFFICIENT;
import static io.trino.cost.PlanNodeStatsAssertion.assertThat;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.iterative.Lookup.noLookup;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.Double.NaN;

public class TestJoinStatsRule
        extends BaseStatsCalculatorTest
{
    private static final String LEFT_JOIN_COLUMN = "left_join_column";
    private static final String LEFT_JOIN_COLUMN_2 = "left_join_column_2";
    private static final String RIGHT_JOIN_COLUMN = "right_join_column";
    private static final String RIGHT_JOIN_COLUMN_2 = "right_join_column_2";
    private static final String LEFT_OTHER_COLUMN = "left_column";
    private static final String RIGHT_OTHER_COLUMN = "right_column";

    private static final double LEFT_ROWS_COUNT = 500.0;
    private static final double RIGHT_ROWS_COUNT = 1000.0;
    private static final double TOTAL_ROWS_COUNT = LEFT_ROWS_COUNT + RIGHT_ROWS_COUNT;
    private static final double LEFT_JOIN_COLUMN_NULLS = 0.3;
    private static final double LEFT_JOIN_COLUMN_2_NULLS = 0.4;
    private static final double LEFT_JOIN_COLUMN_NON_NULLS = 0.7;
    private static final double LEFT_JOIN_COLUMN_2_NON_NULLS = 1 - LEFT_JOIN_COLUMN_2_NULLS;
    private static final int LEFT_JOIN_COLUMN_NDV = 20;
    private static final int LEFT_JOIN_COLUMN_2_NDV = 50;
    private static final double RIGHT_JOIN_COLUMN_NULLS = 0.6;
    private static final double RIGHT_JOIN_COLUMN_2_NULLS = 0.8;
    private static final double RIGHT_JOIN_COLUMN_NON_NULLS = 0.4;
    private static final double RIGHT_JOIN_COLUMN_2_NON_NULLS = 1 - RIGHT_JOIN_COLUMN_2_NULLS;
    private static final int RIGHT_JOIN_COLUMN_NDV = 15;
    private static final int RIGHT_JOIN_COLUMN_2_NDV = 15;

    private static final SymbolStatistics LEFT_JOIN_COLUMN_STATS =
            symbolStatistics(LEFT_JOIN_COLUMN, 0.0, 20.0, LEFT_JOIN_COLUMN_NULLS, LEFT_JOIN_COLUMN_NDV);
    private static final SymbolStatistics LEFT_JOIN_COLUMN_2_STATS =
            symbolStatistics(LEFT_JOIN_COLUMN_2, 0.0, 200.0, LEFT_JOIN_COLUMN_2_NULLS, LEFT_JOIN_COLUMN_2_NDV);
    private static final SymbolStatistics LEFT_OTHER_COLUMN_STATS =
            symbolStatistics(LEFT_OTHER_COLUMN, 42, 42, 0.42, 1);
    private static final SymbolStatistics RIGHT_JOIN_COLUMN_STATS =
            symbolStatistics(RIGHT_JOIN_COLUMN, 5.0, 20.0, RIGHT_JOIN_COLUMN_NULLS, RIGHT_JOIN_COLUMN_NDV);
    private static final SymbolStatistics RIGHT_JOIN_COLUMN_2_STATS =
            symbolStatistics(RIGHT_JOIN_COLUMN_2, 100.0, 200.0, RIGHT_JOIN_COLUMN_2_NULLS, RIGHT_JOIN_COLUMN_2_NDV);
    private static final SymbolStatistics RIGHT_OTHER_COLUMN_STATS =
            symbolStatistics(RIGHT_OTHER_COLUMN, 24, 24, 0.24, 1);
    private static final PlanNodeStatsEstimate LEFT_STATS = planNodeStats(
            LEFT_ROWS_COUNT,
            LEFT_JOIN_COLUMN_STATS,
            LEFT_OTHER_COLUMN_STATS);
    private static final PlanNodeStatsEstimate RIGHT_STATS = planNodeStats(
            RIGHT_ROWS_COUNT,
            RIGHT_JOIN_COLUMN_STATS,
            RIGHT_OTHER_COLUMN_STATS);

    private static final StatsNormalizer NORMALIZER = new StatsNormalizer();
    private static final JoinStatsRule JOIN_STATS_RULE = new JoinStatsRule(
            new FilterStatsCalculator(PLANNER_CONTEXT, new ScalarStatsCalculator(PLANNER_CONTEXT), NORMALIZER),
            NORMALIZER,
            PLANNER_CONTEXT.getMetadata(),
            1.0);

    @Test
    public void testStatsForInnerJoin()
    {
        double innerJoinRowCount = LEFT_ROWS_COUNT * RIGHT_ROWS_COUNT / LEFT_JOIN_COLUMN_NDV * LEFT_JOIN_COLUMN_NON_NULLS * RIGHT_JOIN_COLUMN_NON_NULLS;
        PlanNodeStatsEstimate innerJoinStats = planNodeStats(
                innerJoinRowCount,
                symbolStatistics(LEFT_JOIN_COLUMN, 5.0, 20.0, 0.0, RIGHT_JOIN_COLUMN_NDV),
                symbolStatistics(RIGHT_JOIN_COLUMN, 5.0, 20.0, 0.0, RIGHT_JOIN_COLUMN_NDV),
                LEFT_OTHER_COLUMN_STATS,
                RIGHT_OTHER_COLUMN_STATS);

        assertJoinStats(INNER, LEFT_STATS, RIGHT_STATS, innerJoinStats);
    }

    @Test
    public void testStatsForInnerJoinWithRepeatedClause()
    {
        double clauseSelectivity = 1.0 / LEFT_JOIN_COLUMN_NDV * LEFT_JOIN_COLUMN_NON_NULLS * RIGHT_JOIN_COLUMN_NON_NULLS;
        double innerJoinRowCount = LEFT_ROWS_COUNT * RIGHT_ROWS_COUNT * clauseSelectivity * Math.pow(clauseSelectivity, 0.5);
        PlanNodeStatsEstimate innerJoinStats = planNodeStats(
                innerJoinRowCount,
                symbolStatistics(LEFT_JOIN_COLUMN, 5.0, 20.0, 0.0, RIGHT_JOIN_COLUMN_NDV),
                symbolStatistics(RIGHT_JOIN_COLUMN, 5.0, 20.0, 0.0, RIGHT_JOIN_COLUMN_NDV),
                LEFT_OTHER_COLUMN_STATS,
                RIGHT_OTHER_COLUMN_STATS);

        tester().assertStatsFor(
                        testSessionBuilder().setSystemProperty(JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR, "0.5").build(),
                        pb -> {
                            Symbol leftJoinColumnSymbol = pb.symbol(LEFT_JOIN_COLUMN, DOUBLE);
                            Symbol rightJoinColumnSymbol = pb.symbol(RIGHT_JOIN_COLUMN, DOUBLE);
                            Symbol leftOtherColumnSymbol = pb.symbol(LEFT_OTHER_COLUMN, DOUBLE);
                            Symbol rightOtherColumnSymbol = pb.symbol(RIGHT_OTHER_COLUMN, DOUBLE);
                            return pb.join(
                                    INNER,
                                    pb.values(leftJoinColumnSymbol, leftOtherColumnSymbol),
                                    pb.values(rightJoinColumnSymbol, rightOtherColumnSymbol),
                                    new EquiJoinClause(leftJoinColumnSymbol, rightJoinColumnSymbol),
                                    new EquiJoinClause(leftJoinColumnSymbol, rightJoinColumnSymbol));
                        })
                .withSourceStats(0, LEFT_STATS)
                .withSourceStats(1, RIGHT_STATS)
                .check(stats -> stats.equalTo(innerJoinStats));
    }

    @Test
    public void testStatsForInnerJoinWithTwoEquiClauses()
    {
        double crossJoinRowCount = LEFT_ROWS_COUNT * RIGHT_ROWS_COUNT;
        PlanNodeStatsEstimate innerJoinStats = planNodeStats(
                crossJoinRowCount,
                symbolStatistics(LEFT_JOIN_COLUMN, 5.0, 20.0, 0.0, RIGHT_JOIN_COLUMN_NDV),
                symbolStatistics(RIGHT_JOIN_COLUMN, 5.0, 20.0, 0.0, RIGHT_JOIN_COLUMN_NDV),
                symbolStatistics(LEFT_JOIN_COLUMN_2, 100.0, 200.0, 0.0, RIGHT_JOIN_COLUMN_2_NDV),
                symbolStatistics(RIGHT_JOIN_COLUMN_2, 100.0, 200.0, 0.0, RIGHT_JOIN_COLUMN_2_NDV));

        Function<PlanBuilder, PlanNode> planProvider = pb -> {
            Symbol leftJoinColumnSymbol = pb.symbol(LEFT_JOIN_COLUMN, DOUBLE);
            Symbol rightJoinColumnSymbol = pb.symbol(RIGHT_JOIN_COLUMN, DOUBLE);
            Symbol leftJoinColumnSymbol2 = pb.symbol(LEFT_JOIN_COLUMN_2, DOUBLE);
            Symbol rightJoinColumnSymbol2 = pb.symbol(RIGHT_JOIN_COLUMN_2, DOUBLE);
            return pb.join(
                    INNER,
                    pb.values(leftJoinColumnSymbol, leftJoinColumnSymbol2),
                    pb.values(rightJoinColumnSymbol, rightJoinColumnSymbol2),
                    new EquiJoinClause(leftJoinColumnSymbol2, rightJoinColumnSymbol2),
                    new EquiJoinClause(leftJoinColumnSymbol, rightJoinColumnSymbol));
        };

        // LEFT_JOIN_COLUMN_2 = RIGHT_JOIN_COLUMN_2 is the more selective clause
        double firstClauseSelectivity = 1.0 / LEFT_JOIN_COLUMN_2_NDV * LEFT_JOIN_COLUMN_2_NON_NULLS * RIGHT_JOIN_COLUMN_2_NON_NULLS;
        tester().assertStatsFor(testSessionBuilder().setSystemProperty(JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR, "0").build(), planProvider)
                .withSourceStats(0, planNodeStats(LEFT_ROWS_COUNT, LEFT_JOIN_COLUMN_STATS, LEFT_JOIN_COLUMN_2_STATS))
                .withSourceStats(1, planNodeStats(RIGHT_ROWS_COUNT, RIGHT_JOIN_COLUMN_STATS, RIGHT_JOIN_COLUMN_2_STATS))
                .check(stats -> stats.equalTo(innerJoinStats.mapOutputRowCount(rowCount -> rowCount * firstClauseSelectivity)));

        double secondClauseSelectivity = 1.0 / LEFT_JOIN_COLUMN_NDV * LEFT_JOIN_COLUMN_NON_NULLS * RIGHT_JOIN_COLUMN_NON_NULLS;
        tester().assertStatsFor(testSessionBuilder().setSystemProperty(JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR, "1").build(), planProvider)
                .withSourceStats(0, planNodeStats(LEFT_ROWS_COUNT, LEFT_JOIN_COLUMN_STATS, LEFT_JOIN_COLUMN_2_STATS))
                .withSourceStats(1, planNodeStats(RIGHT_ROWS_COUNT, RIGHT_JOIN_COLUMN_STATS, RIGHT_JOIN_COLUMN_2_STATS))
                .check(stats -> stats.equalTo(innerJoinStats.mapOutputRowCount(rowCount -> rowCount * firstClauseSelectivity * secondClauseSelectivity)));

        tester().assertStatsFor(testSessionBuilder().setSystemProperty(JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR, "0.5").build(), planProvider)
                .withSourceStats(0, planNodeStats(LEFT_ROWS_COUNT, LEFT_JOIN_COLUMN_STATS, LEFT_JOIN_COLUMN_2_STATS))
                .withSourceStats(1, planNodeStats(RIGHT_ROWS_COUNT, RIGHT_JOIN_COLUMN_STATS, RIGHT_JOIN_COLUMN_2_STATS))
                .check(stats -> stats.equalTo(innerJoinStats.mapOutputRowCount(
                        rowCount -> rowCount * firstClauseSelectivity * Math.pow(secondClauseSelectivity, 0.5))));
    }

    @Test
    public void testStatsForInnerJoinWithTwoEquiClausesAndNonEqualityFunction()
    {
        // LEFT_JOIN_COLUMN_2 = RIGHT_JOIN_COLUMN_2 is the more selective clause
        double firstClauseSelectivity = 1.0 / LEFT_JOIN_COLUMN_2_NDV * LEFT_JOIN_COLUMN_2_NON_NULLS * RIGHT_JOIN_COLUMN_2_NON_NULLS;
        double secondClauseSelectivity = 1.0 / LEFT_JOIN_COLUMN_NDV * LEFT_JOIN_COLUMN_NON_NULLS * RIGHT_JOIN_COLUMN_NON_NULLS;
        double innerJoinRowCount = LEFT_ROWS_COUNT * RIGHT_ROWS_COUNT * firstClauseSelectivity
                * Math.pow(secondClauseSelectivity, 0.5)
                * 0.3333333333; // LEFT_JOIN_COLUMN < 10 non equality filter
        PlanNodeStatsEstimate innerJoinStats = planNodeStats(
                innerJoinRowCount,
                symbolStatistics(LEFT_JOIN_COLUMN, 5.0, 10.0, 0.0, RIGHT_JOIN_COLUMN_NDV * 0.3333333333),
                symbolStatistics(RIGHT_JOIN_COLUMN, 5.0, 20.0, 0.0, RIGHT_JOIN_COLUMN_NDV),
                symbolStatistics(LEFT_JOIN_COLUMN_2, 100.0, 200.0, 0.0, RIGHT_JOIN_COLUMN_2_NDV),
                symbolStatistics(RIGHT_JOIN_COLUMN_2, 100.0, 200.0, 0.0, RIGHT_JOIN_COLUMN_2_NDV));

        tester().assertStatsFor(
                        testSessionBuilder().setSystemProperty(JOIN_MULTI_CLAUSE_INDEPENDENCE_FACTOR, "0.5").build(),
                        pb -> {
                            Symbol leftJoinColumnSymbol = pb.symbol(LEFT_JOIN_COLUMN, DOUBLE);
                            Symbol rightJoinColumnSymbol = pb.symbol(RIGHT_JOIN_COLUMN, DOUBLE);
                            Symbol leftJoinColumnSymbol2 = pb.symbol(LEFT_JOIN_COLUMN_2, DOUBLE);
                            Symbol rightJoinColumnSymbol2 = pb.symbol(RIGHT_JOIN_COLUMN_2, DOUBLE);
                            Expression leftJoinColumnLessThanTen = comparison(ComparisonOperator.LESS_THAN, leftJoinColumnSymbol.toSymbolReference(), new Constant(DOUBLE, 10.0));
                            return pb.join(
                                    INNER,
                                    pb.values(leftJoinColumnSymbol, leftJoinColumnSymbol2),
                                    pb.values(rightJoinColumnSymbol, rightJoinColumnSymbol2),
                                    ImmutableList.of(new EquiJoinClause(leftJoinColumnSymbol2, rightJoinColumnSymbol2), new EquiJoinClause(leftJoinColumnSymbol, rightJoinColumnSymbol)),
                                    ImmutableList.of(leftJoinColumnSymbol, leftJoinColumnSymbol2),
                                    ImmutableList.of(rightJoinColumnSymbol, rightJoinColumnSymbol2),
                                    Optional.of(leftJoinColumnLessThanTen));
                        })
                .withSourceStats(0, planNodeStats(LEFT_ROWS_COUNT, LEFT_JOIN_COLUMN_STATS, LEFT_JOIN_COLUMN_2_STATS))
                .withSourceStats(1, planNodeStats(RIGHT_ROWS_COUNT, RIGHT_JOIN_COLUMN_STATS, RIGHT_JOIN_COLUMN_2_STATS))
                .check(stats -> stats.equalTo(innerJoinStats));
    }

    @Test
    public void testJoinComplementStats()
    {
        PlanNodeStatsEstimate expected = planNodeStats(
                LEFT_ROWS_COUNT * (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4),
                symbolStatistics(LEFT_JOIN_COLUMN, 0.0, 20.0, LEFT_JOIN_COLUMN_NULLS / (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4), 5),
                LEFT_OTHER_COLUMN_STATS);
        PlanNodeStatsEstimate actual = JOIN_STATS_RULE.calculateJoinComplementStats(
                Optional.empty(),
                ImmutableList.of(new EquiJoinClause(new Symbol(DOUBLE, LEFT_JOIN_COLUMN), new Symbol(DOUBLE, RIGHT_JOIN_COLUMN))),
                LEFT_STATS,
                RIGHT_STATS);
        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testRightJoinComplementStats()
    {
        PlanNodeStatsEstimate expected = NORMALIZER.normalize(
                planNodeStats(
                        RIGHT_ROWS_COUNT * RIGHT_JOIN_COLUMN_NULLS,
                        symbolStatistics(RIGHT_JOIN_COLUMN, NaN, NaN, 1.0, 0),
                        RIGHT_OTHER_COLUMN_STATS));
        PlanNodeStatsEstimate actual = JOIN_STATS_RULE.calculateJoinComplementStats(
                Optional.empty(),
                ImmutableList.of(new EquiJoinClause(new Symbol(DOUBLE, RIGHT_JOIN_COLUMN), new Symbol(DOUBLE, LEFT_JOIN_COLUMN))),
                RIGHT_STATS,
                LEFT_STATS);
        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testLeftJoinComplementStatsWithNoClauses()
    {
        PlanNodeStatsEstimate expected = NORMALIZER.normalize(LEFT_STATS.mapOutputRowCount(_ -> 0.0));
        PlanNodeStatsEstimate actual = JOIN_STATS_RULE.calculateJoinComplementStats(
                Optional.empty(),
                ImmutableList.of(),
                LEFT_STATS,
                RIGHT_STATS);
        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testLeftJoinComplementStatsWithMultipleClauses()
    {
        PlanNodeStatsEstimate expected = planNodeStats(
                LEFT_ROWS_COUNT * (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4),
                symbolStatistics(LEFT_JOIN_COLUMN, 0.0, 20.0, LEFT_JOIN_COLUMN_NULLS / (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4), 5),
                LEFT_OTHER_COLUMN_STATS)
                .mapOutputRowCount(rowCount -> rowCount / UNKNOWN_FILTER_COEFFICIENT);
        PlanNodeStatsEstimate actual = JOIN_STATS_RULE.calculateJoinComplementStats(
                Optional.empty(),
                ImmutableList.of(new EquiJoinClause(new Symbol(DOUBLE, LEFT_JOIN_COLUMN), new Symbol(DOUBLE, RIGHT_JOIN_COLUMN)), new EquiJoinClause(new Symbol(DOUBLE, LEFT_OTHER_COLUMN), new Symbol(DOUBLE, RIGHT_OTHER_COLUMN))),
                LEFT_STATS,
                RIGHT_STATS);
        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testStatsForLeftAndRightJoin()
    {
        double innerJoinRowCount = LEFT_ROWS_COUNT * RIGHT_ROWS_COUNT / LEFT_JOIN_COLUMN_NDV * LEFT_JOIN_COLUMN_NON_NULLS * RIGHT_JOIN_COLUMN_NON_NULLS;
        double joinComplementRowCount = LEFT_ROWS_COUNT * (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4);
        double joinComplementColumnNulls = LEFT_JOIN_COLUMN_NULLS / (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4);
        double totalRowCount = innerJoinRowCount + joinComplementRowCount;

        PlanNodeStatsEstimate leftJoinStats = planNodeStats(
                totalRowCount,
                symbolStatistics(LEFT_JOIN_COLUMN, 0.0, 20.0, joinComplementColumnNulls * joinComplementRowCount / totalRowCount, LEFT_JOIN_COLUMN_NDV),
                LEFT_OTHER_COLUMN_STATS,
                symbolStatistics(RIGHT_JOIN_COLUMN, 5.0, 20.0, joinComplementRowCount / totalRowCount, RIGHT_JOIN_COLUMN_NDV),
                symbolStatistics(RIGHT_OTHER_COLUMN, 24, 24, (0.24 * innerJoinRowCount + joinComplementRowCount) / totalRowCount, 1));

        assertJoinStats(LEFT, LEFT_STATS, RIGHT_STATS, leftJoinStats);
        assertJoinStats(RIGHT, RIGHT_JOIN_COLUMN, RIGHT_OTHER_COLUMN, LEFT_JOIN_COLUMN, LEFT_OTHER_COLUMN, RIGHT_STATS, LEFT_STATS, leftJoinStats);
    }

    @Test
    public void testLeftJoinMissingStats()
    {
        PlanNodeStatsEstimate leftStats = planNodeStats(
                1,
                new SymbolStatistics(LEFT_JOIN_COLUMN, SymbolStatsEstimate.unknown()),
                new SymbolStatistics(LEFT_OTHER_COLUMN, SymbolStatsEstimate.unknown()));
        PlanNodeStatsEstimate rightStats = planNodeStats(
                1,
                new SymbolStatistics(RIGHT_JOIN_COLUMN, SymbolStatsEstimate.unknown()),
                new SymbolStatistics(RIGHT_OTHER_COLUMN, SymbolStatsEstimate.unknown()));
        assertJoinStats(LEFT, leftStats, rightStats, PlanNodeStatsEstimate.unknown());
    }

    @Test
    public void testStatsForFullJoin()
    {
        double innerJoinRowCount = LEFT_ROWS_COUNT * RIGHT_ROWS_COUNT / LEFT_JOIN_COLUMN_NDV * LEFT_JOIN_COLUMN_NON_NULLS * RIGHT_JOIN_COLUMN_NON_NULLS;
        double leftJoinComplementRowCount = LEFT_ROWS_COUNT * (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4);
        double leftJoinComplementColumnNulls = LEFT_JOIN_COLUMN_NULLS / (LEFT_JOIN_COLUMN_NULLS + LEFT_JOIN_COLUMN_NON_NULLS / 4);
        double rightJoinComplementRowCount = RIGHT_ROWS_COUNT * RIGHT_JOIN_COLUMN_NULLS;
        double rightJoinComplementColumnNulls = 1.0;
        double totalRowCount = innerJoinRowCount + leftJoinComplementRowCount + rightJoinComplementRowCount;

        PlanNodeStatsEstimate leftJoinStats = planNodeStats(
                totalRowCount,
                symbolStatistics(LEFT_JOIN_COLUMN, 0.0, 20.0, (leftJoinComplementColumnNulls * leftJoinComplementRowCount + rightJoinComplementRowCount) / totalRowCount, LEFT_JOIN_COLUMN_NDV),
                symbolStatistics(LEFT_OTHER_COLUMN, 42, 42, (0.42 * (innerJoinRowCount + leftJoinComplementRowCount) + rightJoinComplementRowCount) / totalRowCount, 1),
                symbolStatistics(RIGHT_JOIN_COLUMN, 5.0, 20.0, (rightJoinComplementColumnNulls * rightJoinComplementRowCount + leftJoinComplementRowCount) / totalRowCount, RIGHT_JOIN_COLUMN_NDV),
                symbolStatistics(RIGHT_OTHER_COLUMN, 24, 24, (0.24 * (innerJoinRowCount + rightJoinComplementRowCount) + leftJoinComplementRowCount) / totalRowCount, 1));

        assertJoinStats(FULL, LEFT_STATS, RIGHT_STATS, leftJoinStats);
    }

    @Test
    public void testAddJoinComplementStats()
    {
        double statsToAddNdv = 5;
        PlanNodeStatsEstimate statsToAdd = planNodeStats(
                RIGHT_ROWS_COUNT,
                symbolStatistics(LEFT_JOIN_COLUMN, 0.0, 5.0, 0.2, statsToAddNdv));

        PlanNodeStatsEstimate addedStats = planNodeStats(
                TOTAL_ROWS_COUNT,
                symbolStatistics(LEFT_JOIN_COLUMN, 0.0, 20.0, (LEFT_ROWS_COUNT * LEFT_JOIN_COLUMN_NULLS + RIGHT_ROWS_COUNT * 0.2) / TOTAL_ROWS_COUNT, LEFT_JOIN_COLUMN_NDV),
                symbolStatistics(LEFT_OTHER_COLUMN, 42, 42, (0.42 * LEFT_ROWS_COUNT + RIGHT_ROWS_COUNT) / TOTAL_ROWS_COUNT, 1));

        assertThat(JOIN_STATS_RULE.addJoinComplementStats(
                LEFT_STATS,
                LEFT_STATS,
                statsToAdd))
                .equalTo(addedStats);
    }

    @Test
    public void testUnknownInputStats()
    {
        assertJoinStats(INNER, PlanNodeStatsEstimate.unknown(), RIGHT_STATS, PlanNodeStatsEstimate.unknown());
        assertJoinStats(INNER, LEFT_STATS, PlanNodeStatsEstimate.unknown(), PlanNodeStatsEstimate.unknown());
        assertJoinStats(INNER, PlanNodeStatsEstimate.unknown(), PlanNodeStatsEstimate.unknown(), PlanNodeStatsEstimate.unknown());
    }

    @Test
    public void testZeroInputStats()
    {
        PlanNodeStatsEstimate zeroLeftStats = planNodeStats(
                0,
                new SymbolStatistics(LEFT_JOIN_COLUMN, SymbolStatsEstimate.zero()),
                new SymbolStatistics(LEFT_OTHER_COLUMN, SymbolStatsEstimate.zero()));
        PlanNodeStatsEstimate zeroRightStats = planNodeStats(
                0,
                new SymbolStatistics(RIGHT_JOIN_COLUMN, SymbolStatsEstimate.zero()),
                new SymbolStatistics(RIGHT_OTHER_COLUMN, SymbolStatsEstimate.zero()));
        PlanNodeStatsEstimate zeroResultStats = planNodeStats(
                0,
                new SymbolStatistics(LEFT_JOIN_COLUMN, SymbolStatsEstimate.zero()),
                new SymbolStatistics(LEFT_OTHER_COLUMN, SymbolStatsEstimate.zero()),
                new SymbolStatistics(RIGHT_JOIN_COLUMN, SymbolStatsEstimate.zero()),
                new SymbolStatistics(RIGHT_OTHER_COLUMN, SymbolStatsEstimate.zero()));

        assertJoinStats(INNER, zeroLeftStats, RIGHT_STATS, zeroResultStats);
        assertJoinStats(INNER, LEFT_STATS, zeroRightStats, zeroResultStats);
        assertJoinStats(INNER, zeroLeftStats, zeroRightStats, zeroResultStats);
    }

    /**
     * Flipped and re-distributed copies of an inner join get the same estimate.
     */
    @Test
    public void testStatsDoNotDependOnDistributionTypeOrBuildSide()
    {
        PlanNodeStatsEstimate expected = joinStats(join -> join);

        Assertions.assertThat(joinStats(JoinNode::flipChildren)).isEqualTo(expected);
        Assertions.assertThat(joinStats(join -> join.withDistributionType(PARTITIONED))).isEqualTo(expected);
        Assertions.assertThat(joinStats(join -> join.withDistributionType(REPLICATED))).isEqualTo(expected);
        Assertions.assertThat(joinStats(join -> join.flipChildren().withDistributionType(PARTITIONED))).isEqualTo(expected);
        Assertions.assertThat(joinStats(join -> join.flipChildren().withDistributionType(REPLICATED))).isEqualTo(expected);
    }

    @Test
    public void testWideInnerJoinLazyStatsExactParityWithFilterAndDynamicNulls()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        DecimalType decimalType = DecimalType.createDecimalType(10, 2);

        List<Symbol> leftSymbols = new ArrayList<>();
        List<Symbol> rightSymbols = new ArrayList<>();
        PlanNodeStatsEstimate.Builder leftStatsBuilder = PlanNodeStatsEstimate.builder().setOutputRowCount(100_000.0);
        PlanNodeStatsEstimate.Builder rightStatsBuilder = PlanNodeStatsEstimate.builder().setOutputRowCount(5_000.0);

        Symbol leftKey = new Symbol(BIGINT, "lk");
        Symbol rightKey = new Symbol(BIGINT, "rk");
        Symbol leftFilterCol = new Symbol(DOUBLE, "lf");
        Symbol rightFilterCol = new Symbol(DOUBLE, "rf");
        leftSymbols.add(leftKey);
        leftSymbols.add(leftFilterCol);
        rightSymbols.add(rightKey);
        rightSymbols.add(rightFilterCol);

        leftStatsBuilder.addSymbolStatistics(leftKey, new SymbolStatsEstimate(1, 50_000, 0.05, NaN, 40_000));
        rightStatsBuilder.addSymbolStatistics(rightKey, new SymbolStatsEstimate(1, 50_000, 0.1, NaN, 5_000));
        leftStatsBuilder.addSymbolStatistics(leftFilterCol, new SymbolStatsEstimate(0, 1_000, 0.1, NaN, 10_000));
        rightStatsBuilder.addSymbolStatistics(rightFilterCol, new SymbolStatsEstimate(0, 1_200, 0.05, NaN, 4_000));

        // Add wide mixed columns: VARCHAR with high NDV & non-zero nullsFraction (triggers StatsNormalizer nulls adjustment),
        // BIGINT, DOUBLE, DECIMAL, and unknown-stats columns.
        for (int i = 0; i < 24; i++) {
            Symbol ls = switch (i % 4) {
                case 0 -> new Symbol(VARCHAR, "lv_" + i);
                case 1 -> new Symbol(BIGINT, "lb_" + i);
                case 2 -> new Symbol(DOUBLE, "ld_" + i);
                default -> new Symbol(decimalType, "lm_" + i);
            };
            Symbol rs = switch (i % 4) {
                case 0 -> new Symbol(VARCHAR, "rv_" + i);
                case 1 -> new Symbol(BIGINT, "rb_" + i);
                case 2 -> new Symbol(DOUBLE, "rd_" + i);
                default -> new Symbol(decimalType, "rm_" + i);
            };
            leftSymbols.add(ls);
            rightSymbols.add(rs);
            if (i < 20) {
                // High NDV + non-zero nullsFraction forces StatsNormalizer to adjust nullsFraction when join rows shrink
                double nulls = 0.05 + (i % 5) * 0.08;
                double avgSize = (i % 4 == 0) ? (15.0 + i * 3.0) : NaN;
                leftStatsBuilder.addSymbolStatistics(ls, new SymbolStatsEstimate(
                        i % 4 == 0 ? Double.NEGATIVE_INFINITY : 0,
                        i % 4 == 0 ? Double.POSITIVE_INFINITY : 50_000,
                        nulls,
                        avgSize,
                        30_000 + i * 1_000));
                rightStatsBuilder.addSymbolStatistics(rs, new SymbolStatsEstimate(
                        i % 4 == 0 ? Double.NEGATIVE_INFINITY : 0,
                        i % 4 == 0 ? Double.POSITIVE_INFINITY : 5_000,
                        nulls,
                        avgSize,
                        4_000 + i * 20));
            }
        }

        PlanNodeStatsEstimate leftStats = NORMALIZER.normalize(leftStatsBuilder.build(), leftSymbols);
        PlanNodeStatsEstimate rightStats = NORMALIZER.normalize(rightStatsBuilder.build(), rightSymbols);
        PlanNode leftNode = new ValuesNode(idAllocator.getNextId(), leftSymbols, ImmutableList.of());
        PlanNode rightNode = new ValuesNode(idAllocator.getNextId(), rightSymbols, ImmutableList.of());

        // Drop rightKey from output to also exercise dropped-symbol handling
        List<Symbol> rightOutputs = rightSymbols.subList(1, rightSymbols.size());
        Expression nonEquiFilter = comparison(ComparisonOperator.LESS_THAN, leftFilterCol.toSymbolReference(), rightFilterCol.toSymbolReference());

        JoinNode join = new JoinNode(
                idAllocator.getNextId(),
                INNER,
                leftNode,
                rightNode,
                ImmutableList.of(new EquiJoinClause(leftKey, rightKey)),
                leftSymbols,
                rightOutputs,
                false,
                Optional.of(nonEquiFilter),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        Map<PlanNode, PlanNodeStatsEstimate> sourceStats = ImmutableMap.of(leftNode, leftStats, rightNode, rightStats);
        StatsProvider statsProvider = node -> sourceStats.getOrDefault(node, PlanNodeStatsEstimate.unknown());
        StatsCalculator.Context context = new StatsCalculator.Context(
                statsProvider,
                noLookup(),
                testSessionBuilder().build(),
                _ -> TableStatistics.empty(),
                RuntimeInfoProvider.noImplementation());

        PlanNodeStatsEstimate lazyStats = JOIN_STATS_RULE.calculate(join, context).orElseThrow();
        Assertions.assertThat(lazyStats.isLazy()).isTrue();

        // Compute output sizes BEFORE materialization so the lazy fast path is exercised
        double lazyOrigSize = lazyStats.getOutputSizeInBytes(join.getOutputSymbols());
        double lazyFlippedSize = lazyStats.getOutputSizeInBytes(join.flipChildren().getOutputSymbols());

        // Materialize into an eager estimate and compare bit-for-bit against eager computation
        PlanNodeStatsEstimate materializedEager = new PlanNodeStatsEstimate(
                lazyStats.getOutputRowCount(),
                lazyStats.getSymbolStatistics());
        Assertions.assertThat(Double.doubleToRawLongBits(lazyOrigSize))
                .isEqualTo(Double.doubleToRawLongBits(materializedEager.getOutputSizeInBytes(join.getOutputSymbols())));
        Assertions.assertThat(Double.doubleToRawLongBits(lazyFlippedSize))
                .isEqualTo(Double.doubleToRawLongBits(materializedEager.getOutputSizeInBytes(join.flipChildren().getOutputSymbols())));
        Assertions.assertThat(lazyStats.getSymbolStatistics(rightKey)).isEqualTo(SymbolStatsEstimate.unknown());

        // Verify a second wide join stacked on top of the lazy join also matches bit-for-bit
        List<Symbol> thirdSymbols = new ArrayList<>();
        PlanNodeStatsEstimate.Builder thirdStatsBuilder = PlanNodeStatsEstimate.builder().setOutputRowCount(1_000.0);
        Symbol thirdKey = new Symbol(BIGINT, "tk");
        thirdSymbols.add(thirdKey);
        thirdStatsBuilder.addSymbolStatistics(thirdKey, new SymbolStatsEstimate(1, 50_000, 0.02, NaN, 900));
        for (int i = 0; i < 16; i++) {
            Symbol ts = new Symbol(VARCHAR, "tv_" + i);
            thirdSymbols.add(ts);
            thirdStatsBuilder.addSymbolStatistics(ts, new SymbolStatsEstimate(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0.2, 40.0 + i, 700));
        }
        PlanNodeStatsEstimate thirdStats = NORMALIZER.normalize(thirdStatsBuilder.build(), thirdSymbols);
        PlanNode thirdNode = new ValuesNode(idAllocator.getNextId(), thirdSymbols, ImmutableList.of());

        JoinNode topJoin = new JoinNode(
                idAllocator.getNextId(),
                INNER,
                join,
                thirdNode,
                ImmutableList.of(new EquiJoinClause(leftKey, thirdKey)),
                join.getOutputSymbols(),
                thirdSymbols.subList(1, thirdSymbols.size()),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        Map<PlanNode, PlanNodeStatsEstimate> topSourceStats = ImmutableMap.of(join, lazyStats, thirdNode, thirdStats);
        StatsCalculator.Context topContext = new StatsCalculator.Context(
                node -> topSourceStats.getOrDefault(node, PlanNodeStatsEstimate.unknown()),
                noLookup(),
                testSessionBuilder().build(),
                _ -> TableStatistics.empty(),
                RuntimeInfoProvider.noImplementation());
        PlanNodeStatsEstimate topLazy = JOIN_STATS_RULE.calculate(topJoin, topContext).orElseThrow();
        Assertions.assertThat(topLazy.isLazy()).isTrue();

        double topLazyOrigSize = topLazy.getOutputSizeInBytes(topJoin.getOutputSymbols());
        double topLazyFlipSize = topLazy.getOutputSizeInBytes(topJoin.flipChildren().getOutputSymbols());

        PlanNodeStatsEstimate topEager = new PlanNodeStatsEstimate(topLazy.getOutputRowCount(), topLazy.getSymbolStatistics());
        Assertions.assertThat(Double.doubleToRawLongBits(topLazyOrigSize))
                .isEqualTo(Double.doubleToRawLongBits(topEager.getOutputSizeInBytes(topJoin.getOutputSymbols())));
        Assertions.assertThat(Double.doubleToRawLongBits(topLazyFlipSize))
                .isEqualTo(Double.doubleToRawLongBits(topEager.getOutputSizeInBytes(topJoin.flipChildren().getOutputSymbols())));
    }

    /**
     * Calculates the stats of a variant of one inner join, with the sources' stats supplied
     * directly rather than through a provider.
     */
    private static PlanNodeStatsEstimate joinStats(Function<JoinNode, JoinNode> variant)
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        Symbol leftJoinColumnSymbol = new Symbol(DOUBLE, LEFT_JOIN_COLUMN);
        Symbol rightJoinColumnSymbol = new Symbol(DOUBLE, RIGHT_JOIN_COLUMN);
        Symbol leftOtherColumnSymbol = new Symbol(DOUBLE, LEFT_OTHER_COLUMN);
        Symbol rightOtherColumnSymbol = new Symbol(DOUBLE, RIGHT_OTHER_COLUMN);

        PlanNode left = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(leftJoinColumnSymbol, leftOtherColumnSymbol), ImmutableList.of());
        PlanNode right = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(rightJoinColumnSymbol, rightOtherColumnSymbol), ImmutableList.of());
        JoinNode join = new JoinNode(
                idAllocator.getNextId(),
                INNER,
                left,
                right,
                ImmutableList.of(new EquiJoinClause(leftJoinColumnSymbol, rightJoinColumnSymbol)),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        Map<PlanNode, PlanNodeStatsEstimate> sourceStats = ImmutableMap.of(left, LEFT_STATS, right, RIGHT_STATS);
        StatsProvider statsProvider = node -> sourceStats.getOrDefault(node, PlanNodeStatsEstimate.unknown());
        return JOIN_STATS_RULE
                .calculate(
                        variant.apply(join),
                        new StatsCalculator.Context(statsProvider, noLookup(), testSessionBuilder().build(), _ -> TableStatistics.empty(), RuntimeInfoProvider.noImplementation()))
                .orElseThrow();
    }

    private void assertJoinStats(JoinType joinType, PlanNodeStatsEstimate leftStats, PlanNodeStatsEstimate rightStats, PlanNodeStatsEstimate resultStats)
    {
        assertJoinStats(joinType, LEFT_JOIN_COLUMN, LEFT_OTHER_COLUMN, RIGHT_JOIN_COLUMN, RIGHT_OTHER_COLUMN, leftStats, rightStats, resultStats);
    }

    private void assertJoinStats(JoinType joinType, String leftJoinColumn, String leftOtherColumn, String rightJoinColumn, String rightOtherColumn, PlanNodeStatsEstimate leftStats, PlanNodeStatsEstimate rightStats, PlanNodeStatsEstimate resultStats)
    {
        tester()
                .assertStatsFor(pb -> {
                    Symbol leftJoinColumnSymbol = pb.symbol(leftJoinColumn, DOUBLE);
                    Symbol rightJoinColumnSymbol = pb.symbol(rightJoinColumn, DOUBLE);
                    Symbol leftOtherColumnSymbol = pb.symbol(leftOtherColumn, DOUBLE);
                    Symbol rightOtherColumnSymbol = pb.symbol(rightOtherColumn, DOUBLE);
                    return pb
                            .join(
                                    joinType,
                                    pb.values(leftJoinColumnSymbol, leftOtherColumnSymbol),
                                    pb.values(rightJoinColumnSymbol, rightOtherColumnSymbol),
                                    new EquiJoinClause(leftJoinColumnSymbol, rightJoinColumnSymbol));
                })
                .withSourceStats(0, leftStats)
                .withSourceStats(1, rightStats)
                .check(JOIN_STATS_RULE, stats -> stats.equalTo(resultStats));
    }

    private static PlanNodeStatsEstimate planNodeStats(double rowCount, SymbolStatistics... symbolStatistics)
    {
        PlanNodeStatsEstimate.Builder builder = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(rowCount);
        for (SymbolStatistics symbolStatistic : symbolStatistics) {
            builder.addSymbolStatistics(symbolStatistic.symbol, symbolStatistic.estimate);
        }
        return builder.build();
    }

    private static SymbolStatistics symbolStatistics(String symbolName, double low, double high, double nullsFraction, double ndv)
    {
        return new SymbolStatistics(
                new Symbol(DOUBLE, symbolName),
                SymbolStatsEstimate.builder()
                        .setLowValue(low)
                        .setHighValue(high)
                        .setNullsFraction(nullsFraction)
                        .setDistinctValuesCount(ndv)
                        .build());
    }

    private static class SymbolStatistics
    {
        final Symbol symbol;
        final SymbolStatsEstimate estimate;

        SymbolStatistics(String symbolName, SymbolStatsEstimate estimate)
        {
            this(new Symbol(DOUBLE, symbolName), estimate);
        }

        SymbolStatistics(Symbol symbol, SymbolStatsEstimate estimate)
        {
            this.symbol = symbol;
            this.estimate = estimate;
        }
    }
}
