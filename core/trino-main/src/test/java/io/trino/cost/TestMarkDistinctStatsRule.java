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
import org.junit.jupiter.api.Test;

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
    public void testSourceStatsPassThrough()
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
                                .setNullsFraction(0)
                                .build())));
    }

    @Test
    public void testUnknownSourceRows()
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
                        .symbolStats("x", assertion -> assertion.isEqualTo(xStats)));
    }
}
