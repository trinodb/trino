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

import com.google.common.collect.ImmutableSet;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Symbol;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.RandomAccess;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Double.NaN;
import static java.lang.Double.isNaN;
import static java.lang.Math.floor;
import static java.lang.Math.pow;

/**
 * Makes stats consistent. Estimates without symbol statistics are returned unchanged,
 * preserving the identity of PlanNodeStatsEstimate.unknown().
 */
public class StatsNormalizer
{
    public PlanNodeStatsEstimate normalize(PlanNodeStatsEstimate stats)
    {
        return normalize(stats, Optional.empty());
    }

    public PlanNodeStatsEstimate normalize(PlanNodeStatsEstimate stats, Collection<Symbol> outputSymbols)
    {
        return normalize(stats, Optional.of(outputSymbols));
    }

    private PlanNodeStatsEstimate normalize(PlanNodeStatsEstimate stats, Optional<Collection<Symbol>> outputSymbols)
    {
        Map<Symbol, SymbolStatsEstimate> symbolStatistics = stats.getSymbolStatistics();
        if (symbolStatistics.isEmpty()) {
            return stats;
        }

        Set<Symbol> outputSymbolSet = null;
        if (outputSymbols.isPresent()) {
            Collection<Symbol> symbols = outputSymbols.get();
            if (symbols instanceof Set<Symbol> set) {
                outputSymbolSet = set;
            }
            else if (!(symbols instanceof List<Symbol> list && list instanceof RandomAccess && allKeysInOrder(symbolStatistics, list))) {
                outputSymbolSet = ImmutableSet.copyOf(symbols);
            }
        }

        PlanNodeStatsEstimate.Builder normalized = null;
        double outputRowCount = stats.getOutputRowCount();

        for (Map.Entry<Symbol, SymbolStatsEstimate> entry : symbolStatistics.entrySet()) {
            Symbol symbol = entry.getKey();
            if (outputSymbolSet != null && !outputSymbolSet.contains(symbol)) {
                if (normalized == null) {
                    normalized = PlanNodeStatsEstimate.buildFrom(stats);
                }
                normalized.removeSymbolStatistics(symbol);
                continue;
            }

            SymbolStatsEstimate symbolStats = entry.getValue();
            SymbolStatsEstimate normalizedSymbolStats = normalizeSymbolStats(symbol, symbolStats, outputRowCount);
            if (normalizedSymbolStats.isUnknown()) {
                if (normalized == null) {
                    normalized = PlanNodeStatsEstimate.buildFrom(stats);
                }
                normalized.removeSymbolStatistics(symbol);
                continue;
            }
            if (normalizedSymbolStats != symbolStats && !Objects.equals(normalizedSymbolStats, symbolStats)) {
                if (normalized == null) {
                    normalized = PlanNodeStatsEstimate.buildFrom(stats);
                }
                normalized.addSymbolStatistics(symbol, normalizedSymbolStats);
            }
        }

        return normalized == null ? stats : normalized.build();
    }

    // Equi-join statistics follow output order, possibly skipping outputs without statistics.
    // If any key is missing or out of order, fall back to set membership checks.
    private static boolean allKeysInOrder(Map<Symbol, SymbolStatsEstimate> symbolStatistics, List<Symbol> outputSymbols)
    {
        int outputSize = outputSymbols.size();
        if (symbolStatistics.size() > outputSize) {
            return false;
        }
        int index = 0;
        for (Symbol symbol : symbolStatistics.keySet()) {
            while (index < outputSize && !outputSymbols.get(index).equals(symbol)) {
                index++;
            }
            if (index == outputSize) {
                return false;
            }
            index++;
        }
        return true;
    }

    /**
     * Makes a symbol's statistics consistent with the available row count and value range.
     */
    SymbolStatsEstimate normalizeSymbolStats(Symbol symbol, SymbolStatsEstimate symbolStats, double outputRowCount)
    {
        if (isNaN(outputRowCount)) {
            return normalizeSymbolStatsWithoutRowCount(symbol, symbolStats);
        }
        return normalizeSymbolStatsWithRowCount(symbol, symbolStats, outputRowCount);
    }

    /**
     * Calculates consistent stats for a symbol when row count is unavailable.
     */
    private SymbolStatsEstimate normalizeSymbolStatsWithoutRowCount(Symbol symbol, SymbolStatsEstimate symbolStats)
    {
        if (symbolStats.isUnknown()) {
            return SymbolStatsEstimate.unknown();
        }
        double distinctValuesCount = symbolStats.getDistinctValuesCount();

        if (!isNaN(distinctValuesCount)) {
            double maxDistinctValuesByLowHigh = maxDistinctValuesByLowHigh(symbolStats, symbol.type());
            if (distinctValuesCount > maxDistinctValuesByLowHigh) {
                distinctValuesCount = maxDistinctValuesByLowHigh;
            }
        }

        if (distinctValuesCount == 0.0) {
            return SymbolStatsEstimate.zero();
        }

        if (Double.compare(distinctValuesCount, symbolStats.getDistinctValuesCount()) == 0) {
            return symbolStats;
        }

        return SymbolStatsEstimate.buildFrom(symbolStats)
                .setDistinctValuesCount(distinctValuesCount)
                .build();
    }

    /**
     * Calculates consistent stats for a symbol when row count is available.
     */
    private SymbolStatsEstimate normalizeSymbolStatsWithRowCount(Symbol symbol, SymbolStatsEstimate symbolStats, double outputRowCount)
    {
        if (outputRowCount == 0) {
            return SymbolStatsEstimate.zero();
        }

        if (symbolStats.isUnknown()) {
            return SymbolStatsEstimate.unknown();
        }

        checkArgument(outputRowCount > 0, "outputRowCount must be greater than zero: %s", outputRowCount);
        double distinctValuesCount = symbolStats.getDistinctValuesCount();
        double nullsFraction = symbolStats.getNullsFraction();

        if (!isNaN(distinctValuesCount)) {
            double maxDistinctValuesByLowHigh = maxDistinctValuesByLowHigh(symbolStats, symbol.type());
            if (distinctValuesCount > maxDistinctValuesByLowHigh) {
                distinctValuesCount = maxDistinctValuesByLowHigh;
            }

            if (distinctValuesCount > outputRowCount) {
                distinctValuesCount = outputRowCount;
            }

            double nonNullValues = outputRowCount * (1 - nullsFraction);
            if (distinctValuesCount > nonNullValues) {
                double difference = distinctValuesCount - nonNullValues;
                distinctValuesCount -= difference / 2;
                nonNullValues += difference / 2;
                nullsFraction = 1 - nonNullValues / outputRowCount;
            }
        }

        if (distinctValuesCount == 0.0) {
            return SymbolStatsEstimate.zero();
        }

        if (Double.compare(distinctValuesCount, symbolStats.getDistinctValuesCount()) == 0
                && Double.compare(nullsFraction, symbolStats.getNullsFraction()) == 0) {
            return symbolStats;
        }

        return SymbolStatsEstimate.buildFrom(symbolStats)
                .setDistinctValuesCount(distinctValuesCount)
                .setNullsFraction(nullsFraction)
                .build();
    }

    private double maxDistinctValuesByLowHigh(SymbolStatsEstimate symbolStats, Type type)
    {
        double length = symbolStats.getHighValue() - symbolStats.getLowValue();
        if (length == 0.0) {
            return 1;
        }

        if (!isDiscrete(type) || isNaN(length)) {
            return NaN;
        }

        if (type instanceof DecimalType decimalType) {
            length *= pow(10, decimalType.getScale());
        }
        return floor(length + 1);
    }

    private static boolean isDiscrete(Type type)
    {
        return type.equals(IntegerType.INTEGER) ||
                type.equals(BigintType.BIGINT) ||
                type.equals(SmallintType.SMALLINT) ||
                type.equals(TinyintType.TINYINT) ||
                type.equals(BooleanType.BOOLEAN) ||
                type.equals(DateType.DATE) ||
                type instanceof DecimalType;
    }
}
