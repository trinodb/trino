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
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;

public class TestMarkDistinctStatsRule
        extends BaseStatsCalculatorTest
{
    private final SymbolStatsEstimate xStats = SymbolStatsEstimate.builder()
            .setLowValue(1)
            .setHighValue(10)
            .setDistinctValuesCount(5)
            .setNullsFraction(0)
            .setAverageRowSize(8)
            .build();
    private final SymbolStatsEstimate yStats = SymbolStatsEstimate.builder()
            .setDistinctValuesCount(5)
            .setNullsFraction(0.5)
            .build();

    @Test
    public void testDuplicatesExpected()
    {
        tester().assertStatsFor(pb -> pb
                        .markDistinct(
                                pb.symbol("marker", BOOLEAN),
                                ImmutableList.of(pb.symbol("x", DOUBLE)),
                                pb.values(pb.symbol("x", DOUBLE), pb.symbol("y", DOUBLE))))
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(10)
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .addSymbolStatistics(new Symbol(DOUBLE, "y"), yStats)
                        .build())
                .check(check -> check
                        .outputRowsCount(10)
                        .symbolsWithKnownStats(new Symbol(DOUBLE, "x"), new Symbol(DOUBLE, "y"), new Symbol(BOOLEAN, "marker"))
                        .symbolStats("x", assertion -> assertion.isEqualTo(xStats))
                        .symbolStats("y", assertion -> assertion.isEqualTo(yStats))
                        .symbolStats("marker", BOOLEAN, assertion -> assertion.isEqualTo(SymbolStatsEstimate.builder()
                                .setLowValue(0)
                                .setHighValue(1)
                                .setDistinctValuesCount(2)
                                .setNullsFraction(0)
                                .setAverageRowSize(BOOLEAN.getFixedSize())
                                .build())));
    }

    @Test
    public void testAllRowsEstimatedDistinct()
    {
        // Single input row is always distinct even when key statistics are unknown
        tester().assertStatsFor(pb -> pb
                        .markDistinct(
                                pb.symbol("marker", BOOLEAN),
                                ImmutableList.of(pb.symbol("x", DOUBLE)),
                                pb.values(pb.symbol("x", DOUBLE))))
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(1)
                        .build())
                .check(check -> check
                        .outputRowsCount(1)
                        .symbolStats("marker", BOOLEAN, assertion -> assertion.isEqualTo(SymbolStatsEstimate.builder()
                                .setLowValue(1)
                                .setHighValue(1)
                                .setDistinctValuesCount(1)
                                .setNullsFraction(0)
                                .setAverageRowSize(BOOLEAN.getFixedSize())
                                .build())));

        // Estimated distinct groups (5 * (5 + 1) = 30) >= source rows (20)
        tester().assertStatsFor(pb -> pb
                        .markDistinct(
                                pb.symbol("marker", BOOLEAN),
                                ImmutableList.of(pb.symbol("x", DOUBLE), pb.symbol("y", DOUBLE)),
                                pb.values(pb.symbol("x", DOUBLE), pb.symbol("y", DOUBLE))))
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(20)
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .addSymbolStatistics(new Symbol(DOUBLE, "y"), yStats)
                        .build())
                .check(check -> check
                        .outputRowsCount(20)
                        .symbolStats("marker", BOOLEAN, assertion -> assertion.isEqualTo(SymbolStatsEstimate.builder()
                                .setLowValue(1)
                                .setHighValue(1)
                                .setDistinctValuesCount(1)
                                .setNullsFraction(0)
                                .setAverageRowSize(BOOLEAN.getFixedSize())
                                .build())));
    }

    @Test
    public void testAssignUniqueIdFunctionalDependency()
    {
        // LeftJoin fans out 5 outer rows to 10 rows; unique has NDV=5 and functionally determines x (NDV=5),
        // so effective distinct rows is 5 (< 10), not 5 * 5 = 25.
        tester().assertStatsFor(pb -> {
                    Symbol x = pb.symbol("x", BIGINT);
                    Symbol unique = pb.symbol("unique", BIGINT);
                    Symbol rightKey = pb.symbol("right_key", BIGINT);
                    Symbol marker = pb.symbol("marker", BOOLEAN);
                    return pb.markDistinct(
                            marker,
                            ImmutableList.of(x, unique),
                            pb.join(
                                    JoinType.LEFT,
                                    pb.assignUniqueId(unique, pb.values(x)),
                                    pb.values(rightKey),
                                    new JoinNode.EquiJoinClause(x, rightKey)));
                })
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(10)
                        .addSymbolStatistics(new Symbol(BIGINT, "x"), SymbolStatsEstimate.builder()
                                .setLowValue(1)
                                .setHighValue(5)
                                .setDistinctValuesCount(5)
                                .setNullsFraction(0)
                                .build())
                        .addSymbolStatistics(new Symbol(BIGINT, "unique"), SymbolStatsEstimate.builder()
                                .setDistinctValuesCount(5)
                                .setNullsFraction(0)
                                .build())
                        .build())
                .check(check -> check
                        .outputRowsCount(10)
                        .symbolStats("marker", BOOLEAN, assertion -> assertion.isEqualTo(SymbolStatsEstimate.builder()
                                .setLowValue(0)
                                .setHighValue(1)
                                .setDistinctValuesCount(2)
                                .setNullsFraction(0)
                                .setAverageRowSize(BOOLEAN.getFixedSize())
                                .build())));
    }

    @Test
    public void testZeroSourceRows()
    {
        tester().assertStatsFor(pb -> pb
                        .markDistinct(
                                pb.symbol("marker", BOOLEAN),
                                ImmutableList.of(pb.symbol("x", DOUBLE)),
                                pb.values(pb.symbol("x", DOUBLE))))
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(0)
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), SymbolStatsEstimate.zero())
                        .build())
                .check(check -> check
                        .outputRowsCount(0)
                        .symbolStats("x", assertion -> assertion.isEqualTo(SymbolStatsEstimate.zero()))
                        .symbolStats("marker", BOOLEAN, assertion -> assertion.isEqualTo(SymbolStatsEstimate.zero())));
    }

    @Test
    public void testUnknownSourceRowsPreservesSymbolStats()
    {
        tester().assertStatsFor(pb -> pb
                        .markDistinct(
                                pb.symbol("marker", BOOLEAN),
                                ImmutableList.of(pb.symbol("x", DOUBLE)),
                                pb.values(pb.symbol("x", DOUBLE))))
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .build())
                .check(check -> check
                        .outputRowsCountUnknown()
                        .symbolsWithKnownStats(new Symbol(DOUBLE, "x"), new Symbol(BOOLEAN, "marker"))
                        .symbolStats("x", assertion -> assertion.isEqualTo(xStats))
                        .symbolStats("marker", BOOLEAN, assertion -> assertion.isEqualTo(SymbolStatsEstimate.builder()
                                .setNullsFraction(0)
                                .setAverageRowSize(BOOLEAN.getFixedSize())
                                .build())));
    }
}
