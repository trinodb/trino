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
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.StandardErrorCode.MERGE_TARGET_ROW_MULTIPLE_MATCHES;
import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.equalityClause;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.LogicalPlanner.failFunction;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;

public class TestFilterProjectMarkDistinctStatsRule
        extends BaseStatsCalculatorTest
{
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("source_values");

    private final SymbolStatsEstimate xStats = SymbolStatsEstimate.builder()
            .setLowValue(0)
            .setHighValue(10)
            .setDistinctValuesCount(5)
            .setNullsFraction(0)
            .build();
    private final SymbolStatsEstimate yStats = SymbolStatsEstimate.builder()
            .setLowValue(0)
            .setHighValue(100)
            .setDistinctValuesCount(20)
            .setNullsFraction(0)
            .build();

    @Test
    public void testPositiveAndNegativeFilterOnMarker()
    {
        tester().assertStatsFor(pb -> {
                    Symbol x = pb.symbol("x", DOUBLE);
                    Symbol y = pb.symbol("y", DOUBLE);
                    Symbol marker = pb.symbol("marker", BOOLEAN);
                    return pb.filter(
                            marker.toSymbolReference(),
                            pb.markDistinct(marker, ImmutableList.of(x), pb.values(SOURCE_ID, x, y)));
                })
                .withSourceStats(SOURCE_ID, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(100)
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .addSymbolStatistics(new Symbol(DOUBLE, "y"), yStats)
                        .build())
                .check(check -> check
                        .outputRowsCount(5)
                        .symbolStats("x", assertion -> assertion.distinctValuesCount(5).lowValue(0).highValue(10).nullsFraction(0))
                        .symbolStats("y", assertion -> assertion.distinctValuesCount(5).lowValue(0).highValue(100).nullsFraction(0))
                        .symbolStats("marker", BOOLEAN, assertion -> assertion
                                .lowValue(1)
                                .highValue(1)
                                .distinctValuesCount(1)
                                .nullsFraction(0)
                                .averageRowSize(BOOLEAN.getFixedSize())));

        tester().assertStatsFor(pb -> {
                    Symbol x = pb.symbol("x", DOUBLE);
                    Symbol y = pb.symbol("y", DOUBLE);
                    Symbol marker = pb.symbol("marker", BOOLEAN);
                    return pb.filter(
                            not(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), marker.toSymbolReference()),
                            pb.markDistinct(marker, ImmutableList.of(x), pb.values(SOURCE_ID, x, y)));
                })
                .withSourceStats(SOURCE_ID, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(100)
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .addSymbolStatistics(new Symbol(DOUBLE, "y"), yStats)
                        .build())
                .check(check -> check
                        .outputRowsCount(95)
                        .symbolStats("marker", BOOLEAN, assertion -> assertion
                                .lowValue(0)
                                .highValue(0)
                                .distinctValuesCount(1)
                                .nullsFraction(0)
                                .averageRowSize(BOOLEAN.getFixedSize())));
    }

    @Test
    public void testCorrelatedScalarSubqueryDistinctAssertionCapsJoinFanout()
    {
        PlanNode[] joinHolder = new PlanNode[1];

        tester().assertStatsFor(pb -> {
                    Symbol x = pb.symbol("x", BIGINT);
                    Symbol unique = pb.symbol("unique", BIGINT);
                    Symbol y = pb.symbol("y", BIGINT);
                    Symbol isDistinct = pb.symbol("is_distinct", BOOLEAN);
                    Symbol matchOperand = pb.symbol("match_operand", BOOLEAN);
                    Expression assertion = new Match(
                            isDistinct.toSymbolReference(),
                            ImmutableList.of(equalityClause(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), matchOperand, TRUE, TRUE)),
                            new Cast(
                                    failFunction(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), SUBQUERY_MULTIPLE_ROWS, "Scalar sub-query has returned multiple rows"),
                                    BOOLEAN));
                    PlanNode join = pb.join(
                            JoinType.LEFT,
                            pb.assignUniqueId(unique, pb.values(x)),
                            pb.values(y),
                            new JoinNode.EquiJoinClause(x, y));
                    joinHolder[0] = join;
                    return pb.filter(
                            assertion,
                            pb.project(
                                    Assignments.identity(x, isDistinct),
                                    pb.markDistinct(
                                            isDistinct,
                                            ImmutableList.of(x, unique),
                                            join)));
                })
                .withSourceStats(joinHolder[0].getId(), PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(100)
                        .addSymbolStatistics(new Symbol(BIGINT, "x"), SymbolStatsEstimate.builder()
                                .setLowValue(1)
                                .setHighValue(5)
                                .setDistinctValuesCount(5)
                                .setNullsFraction(0)
                                .build())
                        .addSymbolStatistics(new Symbol(BIGINT, "unique"), SymbolStatsEstimate.builder()
                                .setDistinctValuesCount(25)
                                .setNullsFraction(0)
                                .build())
                        .build())
                // LeftJoin estimates 100 rows, but the scalar-subquery assertion caps output at 25 (unique NDV)
                .check(check -> check
                        .outputRowsCount(25)
                        .symbolStatsUnknown("unique", BIGINT)
                        .symbolStats("is_distinct", BOOLEAN, assertion -> assertion
                                .lowValue(1)
                                .highValue(1)
                                .distinctValuesCount(1)
                                .nullsFraction(0)
                                .averageRowSize(BOOLEAN.getFixedSize())));
    }

    @Test
    public void testMergeDistinctAssertionWithUnknownDistinctSymbolStats()
    {
        tester().assertStatsFor(pb -> {
                    Symbol uniqueId = pb.symbol("unique_id", BIGINT);
                    Symbol caseNumber = pb.symbol("case_number", BIGINT);
                    Symbol isDistinct = pb.symbol("is_distinct", BOOLEAN);
                    Expression mergeAssertion = ifExpression(
                            not(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), isDistinct.toSymbolReference()),
                            new Cast(
                                    failFunction(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), MERGE_TARGET_ROW_MULTIPLE_MATCHES, "Multiple matches"),
                                    BOOLEAN),
                            TRUE);
                    return pb.filter(
                            mergeAssertion,
                            pb.markDistinct(
                                    isDistinct,
                                    ImmutableList.of(uniqueId, caseNumber),
                                    pb.values(SOURCE_ID, uniqueId, caseNumber)));
                })
                .withSourceStats(SOURCE_ID, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(40)
                        .addSymbolStatistics(new Symbol(BIGINT, "unique_id"), SymbolStatsEstimate.builder()
                                .setDistinctValuesCount(40)
                                .setNullsFraction(0)
                                .build())
                        .build())
                .check(check -> check
                        .outputRowsCount(40)
                        .symbolStats("is_distinct", BOOLEAN, assertion -> assertion
                                .lowValue(1)
                                .highValue(1)
                                .distinctValuesCount(1)
                                .nullsFraction(0)
                                .averageRowSize(BOOLEAN.getFixedSize())));
    }

    @Test
    public void testMarkerFilterCombinedWithRemainingPredicate()
    {
        tester().assertStatsFor(pb -> {
                    Symbol x = pb.symbol("x", DOUBLE);
                    Symbol y = pb.symbol("y", DOUBLE);
                    Symbol marker = pb.symbol("marker", BOOLEAN);
                    return pb.filter(
                            new Logical(AND, ImmutableList.of(
                                    marker.toSymbolReference(),
                                    comparison(LESS_THAN, new Reference(DOUBLE, "y"), new Constant(DOUBLE, 50.0)))),
                            pb.markDistinct(marker, ImmutableList.of(x), pb.values(SOURCE_ID, x, y)));
                })
                .withSourceStats(SOURCE_ID, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(100)
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .addSymbolStatistics(new Symbol(DOUBLE, "y"), yStats)
                        .build())
                .check(check -> check
                        .outputRowsCount(2.5)
                        .symbolStats("y", assertion -> assertion.lowValue(0).highValue(50).distinctValuesCount(2.5).nullsFraction(0)));
    }
}
