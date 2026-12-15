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
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.WindowNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;

public class TestWindowStatsRule
        extends BaseStatsCalculatorTest
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final ResolvedFunction ROW_NUMBER = FUNCTION_RESOLUTION.resolveFunction("row_number", fromTypes());
    private static final ResolvedFunction RANK = FUNCTION_RESOLUTION.resolveFunction("rank", fromTypes());
    private static final ResolvedFunction AVG = FUNCTION_RESOLUTION.resolveFunction("avg", fromTypes(DOUBLE));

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
                        .window(
                                new DataOrganizationSpecification(ImmutableList.of(pb.symbol("x", DOUBLE)), Optional.empty()),
                                ImmutableMap.of(
                                        pb.symbol("row_number", BIGINT), windowFunction(ROW_NUMBER, ImmutableList.of()),
                                        pb.symbol("rank", BIGINT), windowFunction(RANK, ImmutableList.of()),
                                        pb.symbol("avg", DOUBLE), windowFunction(AVG, ImmutableList.of(pb.symbol("y", DOUBLE)))),
                                pb.values(pb.symbol("x", DOUBLE), pb.symbol("y", DOUBLE))))
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(10)
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .addSymbolStatistics(new Symbol(DOUBLE, "y"), yStats)
                        .build())
                .check(check -> check
                        .outputRowsCount(10)
                        .symbolsWithKnownStats(new Symbol(DOUBLE, "x"), new Symbol(DOUBLE, "y"))
                        .symbolStats("x", assertion -> assertion.isEqualTo(xStats))
                        .symbolStats("y", assertion -> assertion.isEqualTo(yStats)));
    }

    @Test
    public void testUnknownSourceRows()
    {
        tester().assertStatsFor(pb -> pb
                        .window(
                                new DataOrganizationSpecification(ImmutableList.of(pb.symbol("x", DOUBLE)), Optional.empty()),
                                ImmutableMap.of(pb.symbol("row_number", BIGINT), windowFunction(ROW_NUMBER, ImmutableList.of())),
                                pb.values(pb.symbol("x", DOUBLE))))
                .withSourceStats(0, PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(new Symbol(DOUBLE, "x"), xStats)
                        .build())
                .check(check -> check
                        .outputRowsCountUnknown()
                        .symbolStats("x", assertion -> assertion.isEqualTo(xStats)));
    }

    private static WindowNode.Function windowFunction(ResolvedFunction resolvedFunction, List<Symbol> arguments)
    {
        return new WindowNode.Function(
                resolvedFunction,
                arguments.stream()
                        .map(Symbol::toSymbolReference)
                        .collect(toImmutableList()),
                Optional.empty(),
                DEFAULT_FRAME,
                false,
                false);
    }
}
