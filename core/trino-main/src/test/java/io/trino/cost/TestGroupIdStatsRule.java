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
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.PlanNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.Function;

import static io.trino.spi.type.BigintType.BIGINT;

public class TestGroupIdStatsRule
        extends BaseStatsCalculatorTest
{
    private static final Symbol X = new Symbol(BIGINT, "x");
    private static final Symbol Y = new Symbol(BIGINT, "y");
    private static final Symbol A = new Symbol(BIGINT, "a");
    private static final Symbol GROUP_ID = new Symbol(BIGINT, "group_id");

    private static final SymbolStatsEstimate X_STATS = SymbolStatsEstimate.builder()
            .setLowValue(1)
            .setHighValue(10)
            .setDistinctValuesCount(5)
            .setNullsFraction(0.1)
            .setAverageRowSize(8)
            .build();
    private static final SymbolStatsEstimate Y_STATS = SymbolStatsEstimate.builder()
            .setLowValue(0)
            .setHighValue(100)
            .setDistinctValuesCount(50)
            .setNullsFraction(0)
            .setAverageRowSize(8)
            .build();
    private static final SymbolStatsEstimate A_STATS = SymbolStatsEstimate.builder()
            .setLowValue(-5)
            .setHighValue(5)
            .setDistinctValuesCount(11)
            .setNullsFraction(0.3)
            .setAverageRowSize(8)
            .build();

    private static final PlanNodeStatsEstimate SOURCE_STATS = PlanNodeStatsEstimate.builder()
            .setOutputRowCount(100)
            .addSymbolStatistics(X, X_STATS)
            .addSymbolStatistics(Y, Y_STATS)
            .addSymbolStatistics(A, A_STATS)
            .build();

    @Test
    public void testSingleGroupingSetKeepsSourceStats()
    {
        tester().assertStatsFor(groupId(ImmutableList.of(ImmutableList.of(X))))
                .withSourceStats(SOURCE_STATS)
                .check(check -> check
                        .outputRowsCount(100)
                        .symbolStats(X, assertion -> assertion.isEqualTo(X_STATS))
                        .symbolStats(GROUP_ID, assertion -> assertion
                                .lowValue(0)
                                .highValue(0)
                                .distinctValuesCount(1)
                                .nullsFraction(0)
                                .averageRowSize(BIGINT.getFixedSize())));
    }

    @Test
    public void testRowCountMultipliedByGroupingSetCount()
    {
        // a duplicate grouping set is emitted once more, and the global grouping set once per source row too
        tester().assertStatsFor(groupId(ImmutableList.of(ImmutableList.of(X), ImmutableList.of(X), ImmutableList.of(Y), ImmutableList.of())))
                .withSourceStats(SOURCE_STATS)
                .check(check -> check
                        .outputRowsCount(400)
                        .symbolStats(X, assertion -> assertion.nullsFraction((2 * 0.1 + 2) / 4))
                        .symbolStats(Y, assertion -> assertion.nullsFraction(3.0 / 4))
                        .symbolStats(GROUP_ID, assertion -> assertion
                                .lowValue(0)
                                .highValue(3)
                                .distinctValuesCount(4)
                                .nullsFraction(0)
                                .averageRowSize(BIGINT.getFixedSize())));
    }

    @Test
    public void testGlobalGroupingSetOnly()
    {
        tester().assertStatsFor(groupId(ImmutableList.of(ImmutableList.of())))
                .withSourceStats(SOURCE_STATS)
                .check(check -> check
                        .outputRowsCount(100)
                        .symbolsWithKnownStats(GROUP_ID));
    }

    @Test
    public void testUnknownSourceRowCount()
    {
        tester().assertStatsFor(groupId(ImmutableList.of(ImmutableList.of(X), ImmutableList.of(Y))))
                .withSourceStats(PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(X, X_STATS)
                        .addSymbolStatistics(Y, Y_STATS)
                        .build())
                .check(check -> check
                        .outputRowsCountUnknown()
                        .symbolStats(X, assertion -> assertion.nullsFraction((0.1 + 1) / 2))
                        .symbolStats(Y, assertion -> assertion.nullsFraction(0.5))
                        .symbolsWithKnownStats(X, Y, GROUP_ID));
    }

    @Test
    public void testSymbolInSomeGroupingSetsIsNullInTheOthers()
    {
        tester().assertStatsFor(groupId(ImmutableList.of(ImmutableList.of(X), ImmutableList.of(Y), ImmutableList.of())))
                .withSourceStats(SOURCE_STATS)
                .check(check -> check
                        .outputRowsCount(300)
                        .symbolStats(X, assertion -> assertion
                                .lowValue(1)
                                .highValue(10)
                                .distinctValuesCount(5)
                                .nullsFraction((0.1 + 2) / 3)
                                .averageRowSize(8)));
    }

    @Test
    public void testSymbolInAllGroupingSetsKeepsNullsFraction()
    {
        tester().assertStatsFor(groupId(ImmutableList.of(ImmutableList.of(X, Y), ImmutableList.of(X))))
                .withSourceStats(SOURCE_STATS)
                .check(check -> check
                        .outputRowsCount(200)
                        .symbolStats(X, assertion -> assertion.isEqualTo(X_STATS))
                        .symbolStats(Y, assertion -> assertion.nullsFraction(0.5)));
    }

    @Test
    public void testInputMappedToTwoGroupingSymbols()
    {
        Symbol x1 = new Symbol(BIGINT, "x1");
        Symbol x2 = new Symbol(BIGINT, "x2");
        tester().assertStatsFor(pb -> pb.groupId(
                        ImmutableList.of(ImmutableList.of(x1), ImmutableList.of(x2)),
                        ImmutableMap.of(x1, X, x2, X),
                        ImmutableList.of(),
                        GROUP_ID,
                        values(pb)))
                .withSourceStats(SOURCE_STATS)
                .check(check -> check
                        .outputRowsCount(200)
                        .symbolStats(x1, assertion -> assertion
                                .lowValue(1)
                                .highValue(10)
                                .distinctValuesCount(5)
                                .nullsFraction((0.1 + 1) / 2))
                        .symbolStats(x2, assertion -> assertion
                                .lowValue(1)
                                .highValue(10)
                                .distinctValuesCount(5)
                                .nullsFraction((0.1 + 1) / 2))
                        .symbolsWithKnownStats(x1, x2, GROUP_ID));
    }

    @Test
    public void testAggregationArgumentKeepsSourceStats()
    {
        tester().assertStatsFor(pb -> pb.groupId(ImmutableList.of(ImmutableList.of(X), ImmutableList.of()), ImmutableList.of(A), GROUP_ID, values(pb)))
                .withSourceStats(SOURCE_STATS)
                .check(check -> check
                        .outputRowsCount(200)
                        .symbolStats(A, assertion -> assertion.isEqualTo(A_STATS))
                        .symbolsWithKnownStats(X, A, GROUP_ID));
    }

    @Test
    public void testSymbolWithUnknownSourceStatsStaysUnknown()
    {
        tester().assertStatsFor(groupId(ImmutableList.of(ImmutableList.of(X), ImmutableList.of(Y))))
                .withSourceStats(PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(100)
                        .addSymbolStatistics(X, X_STATS)
                        .build())
                .check(check -> check
                        .outputRowsCount(200)
                        .symbolStatsUnknown(Y)
                        .symbolsWithKnownStats(X, GROUP_ID));
    }

    private static Function<PlanBuilder, PlanNode> groupId(List<List<Symbol>> groupingSets)
    {
        return pb -> pb.groupId(groupingSets, ImmutableList.of(), GROUP_ID, values(pb));
    }

    private static PlanNode values(PlanBuilder pb)
    {
        return pb.values(X, Y, A);
    }
}
