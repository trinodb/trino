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
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.MoreMath.firstNonNaN;
import static java.lang.Double.NaN;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPlanNodeStatsEstimate
{
    @Test
    public void testOutputSizeInBytesExactParityWideMixedSchema()
    {
        DecimalType decimalType = DecimalType.createDecimalType(12, 2);
        ImmutableList.Builder<Symbol> symbolsBuilder = ImmutableList.builder();
        PlanNodeStatsEstimate.Builder statsBuilder = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(12_345.6789);

        for (int i = 0; i < 250; i++) {
            Type type = switch (i % 4) {
                case 0 -> VARCHAR;
                case 1 -> BIGINT;
                case 2 -> DOUBLE;
                default -> decimalType;
            };
            Symbol symbol = new Symbol(type, "c_" + i);
            symbolsBuilder.add(symbol);
            if (i % 5 != 0) {
                double nullsFraction = (i % 7) * 0.1;
                double avgRowSize = (type.equals(VARCHAR) && i % 3 != 0) ? (10.5 + (i % 40) * 1.75) : NaN;
                statsBuilder.addSymbolStatistics(symbol, SymbolStatsEstimate.builder()
                        .setNullsFraction(nullsFraction)
                        .setAverageRowSize(avgRowSize)
                        .setDistinctValuesCount(100 + i)
                        .build());
            }
        }

        List<Symbol> symbols = symbolsBuilder.build();
        PlanNodeStatsEstimate estimate = statsBuilder.build();

        double expected = referenceOutputSizeInBytes(estimate, symbols);
        // First call computes and populates cache; second call hits cache
        double actualFirst = estimate.getOutputSizeInBytes(symbols);
        double actualSecond = estimate.getOutputSizeInBytes(symbols);

        assertThat(Double.doubleToRawLongBits(actualFirst)).isEqualTo(Double.doubleToRawLongBits(expected));
        assertThat(Double.doubleToRawLongBits(actualSecond)).isEqualTo(Double.doubleToRawLongBits(expected));

        // Reversed immutable list hits second cache slot
        List<Symbol> reversed = symbols.reversed();
        double expectedReversed = referenceOutputSizeInBytes(estimate, reversed);
        assertThat(Double.doubleToRawLongBits(estimate.getOutputSizeInBytes(reversed)))
                .isEqualTo(Double.doubleToRawLongBits(expectedReversed));
        assertThat(Double.doubleToRawLongBits(estimate.getOutputSizeInBytes(reversed)))
                .isEqualTo(Double.doubleToRawLongBits(expectedReversed));
    }

    @Test
    public void testOutputSizeInBytesFixedWidthIgnoresNullsAndMutableListNotCached()
    {
        Symbol fixedCol = new Symbol(INTEGER, "i");
        Symbol varCol = new Symbol(VARCHAR, "v");
        PlanNodeStatsEstimate estimate = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(100.0)
                .addSymbolStatistics(fixedCol, SymbolStatsEstimate.builder().setNullsFraction(0.75).build())
                .addSymbolStatistics(varCol, SymbolStatsEstimate.builder().setNullsFraction(0.25).setAverageRowSize(20.0).build())
                .build();

        // FixedWidthType occupies 1 (null flag) + 4 (int) = 5 bytes per row regardless of nullsFraction
        assertThat(estimate.getOutputSizeInBytes(ImmutableList.of(fixedCol))).isEqualTo(500.0);
        // VARCHAR occupies 100 (null flag) + 100 * 0.75 * 20 (non-null data) + 100 * 4 (offsets) = 2000 bytes
        assertThat(estimate.getOutputSizeInBytes(ImmutableList.of(varCol))).isEqualTo(2_000.0);

        // Mutable list must not be cached by identity
        List<Symbol> mutable = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            mutable.add(fixedCol);
        }
        assertThat(estimate.getOutputSizeInBytes(mutable)).isEqualTo(3_000.0);
        mutable.add(varCol);
        assertThat(estimate.getOutputSizeInBytes(mutable)).isEqualTo(5_000.0);
    }

    @Test
    public void testOutputSizeInBytesEmptyAndUnknownRowCount()
    {
        Symbol col = new Symbol(BIGINT, "a");
        assertThat(PlanNodeStatsEstimate.unknown().getOutputSizeInBytes(ImmutableList.of())).isEqualTo(0.0);
        assertThat(PlanNodeStatsEstimate.unknown().getOutputSizeInBytes(ImmutableList.of(col))).isNaN();
        assertThat(PlanNodeStatsEstimate.builder().setOutputRowCount(0.0).build().getOutputSizeInBytes(ImmutableList.of(col))).isEqualTo(0.0);
    }

    private static double referenceOutputSizeInBytes(PlanNodeStatsEstimate estimate, List<Symbol> symbols)
    {
        double rowCount = estimate.getOutputRowCount();
        return symbols.stream()
                .mapToDouble(symbol -> {
                    double outputSize = 0;
                    outputSize += rowCount;
                    if (symbol.type() instanceof FixedWidthType fixedType) {
                        outputSize += rowCount * fixedType.getFixedSize();
                    }
                    else {
                        SymbolStatsEstimate symbolStats = estimate.getSymbolStatistics(symbol);
                        double averageRowSize = firstNonNaN(symbolStats.getAverageRowSize(), 50.0);
                        double nullsFraction = firstNonNaN(symbolStats.getNullsFraction(), 0.0);
                        outputSize += rowCount * (1.0 - nullsFraction) * averageRowSize;
                        outputSize += rowCount * Integer.BYTES;
                    }
                    return outputSize;
                })
                .sum();
    }
}
