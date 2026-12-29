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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Symbol;
import jakarta.annotation.Nullable;

import java.util.BitSet;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.util.MoreMath.firstNonNaN;
import static java.lang.Double.NaN;
import static java.lang.Double.isInfinite;
import static java.lang.Double.isNaN;
import static java.lang.Math.floor;
import static java.lang.Math.pow;
import static java.util.Objects.requireNonNull;

public class PlanNodeStatsEstimate
{
    private static final double DEFAULT_DATA_SIZE_PER_COLUMN = 50;
    private static final PlanNodeStatsEstimate UNKNOWN = new PlanNodeStatsEstimate(NaN, ImmutableMap.of());

    private final double outputRowCount;
    // Always non-null for eager estimates; lazily materialized on demand for lazy join estimates
    private volatile Map<Symbol, SymbolStatsEstimate> symbolStatistics;
    @Nullable
    private final LazyJoinStats lazyJoinStats;

    // Two-slot identity cache for getOutputSizeInBytes(ImmutableCollection), covering both
    // orientations of a JoinNode (original and flipped) sharing one cached PlanNodeStatsEstimate
    @Nullable
    private CachedOutputSize cachedOutputSize1;
    @Nullable
    private CachedOutputSize cachedOutputSize2;
    @Nullable
    private LeafSizeInfo cachedLeafSizeInfo1;
    @Nullable
    private LeafSizeInfo cachedLeafSizeInfo2;

    public static PlanNodeStatsEstimate unknown()
    {
        return UNKNOWN;
    }

    @JsonCreator
    public PlanNodeStatsEstimate(
            @JsonProperty("outputRowCount") double outputRowCount,
            @JsonProperty("symbolStatistics") Map<Symbol, SymbolStatsEstimate> symbolStatistics)
    {
        checkArgument(isNaN(outputRowCount) || outputRowCount >= 0, "outputRowCount cannot be negative");
        this.outputRowCount = outputRowCount;
        this.symbolStatistics = ImmutableMap.copyOf(requireNonNull(symbolStatistics, "symbolStatistics is null"));
        this.lazyJoinStats = null;
    }

    private PlanNodeStatsEstimate(double outputRowCount, LazyJoinStats lazyJoinStats)
    {
        checkArgument(isNaN(outputRowCount) || outputRowCount >= 0, "outputRowCount cannot be negative");
        this.outputRowCount = outputRowCount;
        this.symbolStatistics = null;
        this.lazyJoinStats = requireNonNull(lazyJoinStats, "lazyJoinStats is null");
    }

    static PlanNodeStatsEstimate createLazyJoinStats(
            double outputRowCount,
            double crossJoinRowCount,
            double equiJoinRowCount,
            boolean hasFilter,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            Map<Symbol, SymbolStatsEstimate> overrides,
            Set<Symbol> droppedSymbols,
            List<Symbol> leftOutputSymbols,
            List<Symbol> rightOutputSymbols,
            List<Symbol> outputSymbols)
    {
        return new PlanNodeStatsEstimate(
                outputRowCount,
                new LazyJoinStats(
                        outputRowCount,
                        crossJoinRowCount,
                        equiJoinRowCount,
                        hasFilter,
                        leftStats,
                        rightStats,
                        overrides,
                        droppedSymbols,
                        leftOutputSymbols,
                        rightOutputSymbols,
                        outputSymbols));
    }

    int lazyDepth()
    {
        return lazyJoinStats == null ? 0 : lazyJoinStats.depth;
    }

    int lazyLeafCount()
    {
        return lazyJoinStats == null ? 1 : lazyJoinStats.leafCount;
    }

    boolean isLazy()
    {
        return lazyJoinStats != null;
    }

    /**
     * Returns estimated number of rows.
     * Unknown value is represented by {@link Double#NaN}
     */
    @JsonProperty
    public double getOutputRowCount()
    {
        return outputRowCount;
    }

    /**
     * Returns estimated data size.
     * Unknown value is represented by {@link Double#NaN}
     */
    public double getOutputSizeInBytes(Collection<Symbol> outputSymbols)
    {
        requireNonNull(outputSymbols, "outputSymbols is null");

        if (outputSymbols.isEmpty()) {
            return 0.0;
        }
        if (isNaN(outputRowCount)) {
            return NaN;
        }

        CachedOutputSize cached1 = this.cachedOutputSize1;
        if (cached1 != null && cached1.symbols() == outputSymbols) {
            return cached1.sizeInBytes();
        }
        CachedOutputSize cached2 = this.cachedOutputSize2;
        if (cached2 != null && cached2.symbols() == outputSymbols) {
            return cached2.sizeInBytes();
        }

        double result;
        if (lazyJoinStats != null) {
            if (outputRowCount == 0.0) {
                result = 0.0;
            }
            else if (outputSymbols == lazyJoinStats.outputSymbols) {
                result = lazyJoinStats.computeOutputSizeInBytes(outputRowCount, false);
            }
            else if (outputSymbols instanceof List<Symbol> list && lazyJoinStats.matchesFlippedOutputSymbols(list)) {
                result = lazyJoinStats.computeOutputSizeInBytes(outputRowCount, true);
            }
            else {
                result = computeOutputSizeInBytes(outputSymbols);
            }
        }
        else {
            result = computeOutputSizeInBytes(outputSymbols);
        }

        if (this != UNKNOWN && outputSymbols.size() > 4
                && (outputSymbols instanceof ImmutableCollection<?>
                || (lazyJoinStats != null && (outputSymbols == lazyJoinStats.outputSymbols || outputSymbols == lazyJoinStats.cachedFlippedOutputSymbols)))) {
            CachedOutputSize entry = new CachedOutputSize(outputSymbols, result);
            if (cached1 == null) {
                this.cachedOutputSize1 = entry;
            }
            else {
                this.cachedOutputSize2 = entry;
            }
        }
        return result;
    }

    private double computeOutputSizeInBytes(Collection<Symbol> outputSymbols)
    {
        // Exact Kahan compensated summation matching DoubleStream.sum() (Collectors.sumWithCompensation)
        double sum = 0.0;
        double compensation = 0.0;
        double simpleSum = 0.0;

        Map<Symbol, SymbolStatsEstimate> materialized = this.symbolStatistics;
        if (outputSymbols instanceof List<Symbol> list) {
            for (int i = 0; i < list.size(); i++) {
                double value = getOutputSizeForSymbol(list.get(i), materialized);
                double tmp = value - compensation;
                double velvel = sum + tmp;
                compensation = (velvel - sum) - tmp;
                sum = velvel;
                simpleSum += value;
            }
        }
        else {
            for (Symbol symbol : outputSymbols) {
                double value = getOutputSizeForSymbol(symbol, materialized);
                double tmp = value - compensation;
                double velvel = sum + tmp;
                compensation = (velvel - sum) - tmp;
                sum = velvel;
                simpleSum += value;
            }
        }

        double finalSum = sum - compensation;
        if (isNaN(finalSum) && isInfinite(simpleSum)) {
            return simpleSum;
        }
        return finalSum;
    }

    private double getOutputSizeForSymbol(Symbol symbol, @Nullable Map<Symbol, SymbolStatsEstimate> materialized)
    {
        Type type = symbol.type();
        checkArgument(type != null, "type is null");

        double outputSize = 0;

        // account for "is null" boolean array
        outputSize += outputRowCount;

        if (type instanceof FixedWidthType fixedType) {
            outputSize += outputRowCount * fixedType.getFixedSize();
        }
        else {
            SymbolStatsEstimate symbolStats;
            if (materialized != null) {
                symbolStats = materialized.isEmpty()
                        ? SymbolStatsEstimate.unknown()
                        : materialized.getOrDefault(symbol, SymbolStatsEstimate.unknown());
            }
            else {
                symbolStats = getSymbolStatistics(symbol);
            }
            double averageRowSize = firstNonNaN(symbolStats.getAverageRowSize(), DEFAULT_DATA_SIZE_PER_COLUMN);
            double nullsFraction = firstNonNaN(symbolStats.getNullsFraction(), 0d);
            double numberOfNonNullRows = outputRowCount * (1.0 - nullsFraction);
            outputSize += numberOfNonNullRows * averageRowSize;

            // account for offsets array
            outputSize += outputRowCount * Integer.BYTES;
            // TODO some types may have more overhead than just offsets array
        }

        return outputSize;
    }

    public PlanNodeStatsEstimate mapOutputRowCount(Function<Double, Double> mappingFunction)
    {
        return buildFrom(this).setOutputRowCount(mappingFunction.apply(outputRowCount)).build();
    }

    public PlanNodeStatsEstimate mapSymbolColumnStatistics(Symbol symbol, Function<SymbolStatsEstimate, SymbolStatsEstimate> mappingFunction)
    {
        return buildFrom(this)
                .addSymbolStatistics(symbol, mappingFunction.apply(getSymbolStatistics(symbol)))
                .build();
    }

    public SymbolStatsEstimate getSymbolStatistics(Symbol symbol)
    {
        Map<Symbol, SymbolStatsEstimate> materialized = this.symbolStatistics;
        if (materialized != null) {
            return materialized.getOrDefault(symbol, SymbolStatsEstimate.unknown());
        }
        SymbolStatsEstimate found = findSymbolStatistics(symbol);
        return found != null ? found : SymbolStatsEstimate.unknown();
    }

    @Nullable
    SymbolStatsEstimate findSymbolStatistics(Symbol symbol)
    {
        Map<Symbol, SymbolStatsEstimate> materialized = this.symbolStatistics;
        if (materialized != null) {
            return materialized.get(symbol);
        }
        return lazyJoinStats.findSymbolStatistics(symbol);
    }

    @JsonProperty
    public Map<Symbol, SymbolStatsEstimate> getSymbolStatistics()
    {
        return ensureMaterialized();
    }

    public Set<Symbol> getSymbolsWithKnownStatistics()
    {
        return ensureMaterialized().keySet();
    }

    private Map<Symbol, SymbolStatsEstimate> ensureMaterialized()
    {
        Map<Symbol, SymbolStatsEstimate> materialized = this.symbolStatistics;
        if (materialized != null) {
            return materialized;
        }
        materialized = lazyJoinStats.materialize();
        this.symbolStatistics = materialized;
        return materialized;
    }

    private LeafSizeInfo getLeafSizeInfo(List<Symbol> leafOutputSymbols)
    {
        LeafSizeInfo cached1 = this.cachedLeafSizeInfo1;
        if (cached1 != null && cached1.outputSymbols == leafOutputSymbols) {
            return cached1;
        }
        LeafSizeInfo cached2 = this.cachedLeafSizeInfo2;
        if (cached2 != null && cached2.outputSymbols == leafOutputSymbols) {
            return cached2;
        }
        LeafSizeInfo built = LeafSizeInfo.build(leafOutputSymbols, ensureMaterialized());
        if (this != UNKNOWN && leafOutputSymbols instanceof ImmutableCollection<?>) {
            if (cached1 == null) {
                this.cachedLeafSizeInfo1 = built;
            }
            else {
                this.cachedLeafSizeInfo2 = built;
            }
        }
        return built;
    }

    public boolean isOutputRowCountUnknown()
    {
        return isNaN(outputRowCount);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("outputRowCount", outputRowCount)
                .add("symbolStatistics", ensureMaterialized())
                .toString();
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PlanNodeStatsEstimate that = (PlanNodeStatsEstimate) o;
        return Double.compare(outputRowCount, that.outputRowCount) == 0 &&
                Objects.equals(ensureMaterialized(), that.ensureMaterialized());
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(outputRowCount, ensureMaterialized());
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static Builder buildFrom(PlanNodeStatsEstimate other)
    {
        return new Builder(other.getOutputRowCount(), other.ensureMaterialized());
    }

    public static final class Builder
    {
        private double outputRowCount;
        // Shared with the source estimate until the first mutation, then a private copy
        private Map<Symbol, SymbolStatsEstimate> symbolStatistics;
        private boolean ownStatistics;

        public Builder()
        {
            this(NaN, ImmutableMap.of());
        }

        private Builder(double outputRowCount, Map<Symbol, SymbolStatsEstimate> symbolStatistics)
        {
            this.outputRowCount = outputRowCount;
            this.symbolStatistics = symbolStatistics;
            this.ownStatistics = false;
        }

        public Builder setOutputRowCount(double outputRowCount)
        {
            this.outputRowCount = outputRowCount;
            return this;
        }

        public Builder addSymbolStatistics(Symbol symbol, SymbolStatsEstimate statistics)
        {
            mutableStatistics().put(symbol, statistics);
            return this;
        }

        public Builder addSymbolStatistics(Map<Symbol, SymbolStatsEstimate> symbolStatistics)
        {
            mutableStatistics().putAll(symbolStatistics);
            return this;
        }

        public Builder removeSymbolStatistics(Symbol symbol)
        {
            mutableStatistics().remove(symbol);
            return this;
        }

        private Map<Symbol, SymbolStatsEstimate> mutableStatistics()
        {
            if (!ownStatistics) {
                symbolStatistics = new HashMap<>(symbolStatistics);
                ownStatistics = true;
            }
            return symbolStatistics;
        }

        public PlanNodeStatsEstimate build()
        {
            return new PlanNodeStatsEstimate(outputRowCount, symbolStatistics);
        }
    }

    private record CachedOutputSize(Collection<Symbol> symbols, double sizeInBytes) {}

    static SymbolStatsEstimate normalizeSymbolStats(Symbol symbol, SymbolStatsEstimate symbolStats, double outputRowCount)
    {
        if (outputRowCount == 0) {
            return SymbolStatsEstimate.zero();
        }
        if (symbolStats.isUnknown()) {
            return SymbolStatsEstimate.unknown();
        }
        if (isNaN(outputRowCount)) {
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

    private static double maxDistinctValuesByLowHigh(SymbolStatsEstimate symbolStats, Type type)
    {
        if (symbolStats.statisticRange().length() == 0.0) {
            return 1;
        }

        if (!isDiscrete(type)) {
            return NaN;
        }

        double length = symbolStats.getHighValue() - symbolStats.getLowValue();
        if (isNaN(length)) {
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

    private static final class LeafSizeInfo
    {
        final List<Symbol> outputSymbols;
        // >= 0 for FixedWidthType (fixed byte width), -1 for variable-width types
        final int[] fixedSizes;
        final Symbol[] varSymbols;
        final double[] varAvgRowSize;
        final double[] varNullsFraction;
        final double[] varNdv;
        final boolean[] varIsSinglePointRange;
        final boolean[] varIsUnknown;
        final double maxDynamicThreshold;
        final Map<Symbol, Integer> symbolToIndex;
        final Map<Symbol, Integer> varSymbolToVarIndex;

        private LeafSizeInfo(
                List<Symbol> outputSymbols,
                int[] fixedSizes,
                Symbol[] varSymbols,
                double[] varAvgRowSize,
                double[] varNullsFraction,
                double[] varNdv,
                boolean[] varIsSinglePointRange,
                boolean[] varIsUnknown,
                double maxDynamicThreshold,
                Map<Symbol, Integer> symbolToIndex,
                Map<Symbol, Integer> varSymbolToVarIndex)
        {
            this.outputSymbols = outputSymbols;
            this.fixedSizes = fixedSizes;
            this.varSymbols = varSymbols;
            this.varAvgRowSize = varAvgRowSize;
            this.varNullsFraction = varNullsFraction;
            this.varNdv = varNdv;
            this.varIsSinglePointRange = varIsSinglePointRange;
            this.varIsUnknown = varIsUnknown;
            this.maxDynamicThreshold = maxDynamicThreshold;
            this.symbolToIndex = symbolToIndex;
            this.varSymbolToVarIndex = varSymbolToVarIndex;
        }

        static LeafSizeInfo build(List<Symbol> outputSymbols, Map<Symbol, SymbolStatsEstimate> symbolStats)
        {
            int size = outputSymbols.size();
            int[] fixedSizes = new int[size];
            Map<Symbol, Integer> symbolToIndex = new HashMap<>(size * 2);
            int varCount = 0;
            for (int i = 0; i < size; i++) {
                Symbol symbol = outputSymbols.get(i);
                symbolToIndex.putIfAbsent(symbol, i);
                Type type = symbol.type();
                if (type instanceof FixedWidthType fixedType) {
                    fixedSizes[i] = fixedType.getFixedSize();
                }
                else {
                    fixedSizes[i] = -1;
                    varCount++;
                }
            }

            Symbol[] varSymbols = new Symbol[varCount];
            double[] varAvgRowSize = new double[varCount];
            double[] varNullsFraction = new double[varCount];
            double[] varNdv = new double[varCount];
            boolean[] varIsSinglePointRange = new boolean[varCount];
            boolean[] varIsUnknown = new boolean[varCount];
            Map<Symbol, Integer> varSymbolToVarIndex = varCount == 0 ? ImmutableMap.of() : new HashMap<>(varCount * 2);
            double maxDynamicThreshold = 0.0;

            int v = 0;
            for (int i = 0; i < size; i++) {
                if (fixedSizes[i] >= 0) {
                    continue;
                }
                Symbol symbol = outputSymbols.get(i);
                varSymbolToVarIndex.putIfAbsent(symbol, v);
                SymbolStatsEstimate stats = symbolStats.getOrDefault(symbol, SymbolStatsEstimate.unknown());
                varSymbols[v] = symbol;
                varAvgRowSize[v] = firstNonNaN(stats.getAverageRowSize(), DEFAULT_DATA_SIZE_PER_COLUMN);
                double nf = stats.getNullsFraction();
                double ndv = stats.getDistinctValuesCount();
                boolean isUnknown = stats.isUnknown();
                boolean isSinglePoint = !isUnknown && stats.statisticRange().length() == 0.0;
                varNullsFraction[v] = nf;
                varNdv[v] = ndv;
                varIsSinglePointRange[v] = isSinglePoint;
                varIsUnknown[v] = isUnknown;

                if (!isUnknown && !isNaN(ndv)) {
                    if (isSinglePoint && ndv > 1.0) {
                        maxDynamicThreshold = Double.POSITIVE_INFINITY;
                    }
                    else if (ndv == 0.0 && !stats.equals(SymbolStatsEstimate.zero())) {
                        maxDynamicThreshold = Double.POSITIVE_INFINITY;
                    }
                    else if (ndv > 0.0 && !isNaN(nf) && nf > 0.0) {
                        double threshold = nf >= 1.0 ? Double.POSITIVE_INFINITY : ndv / (1.0 - nf);
                        if (threshold > maxDynamicThreshold) {
                            maxDynamicThreshold = threshold;
                        }
                    }
                }
                v++;
            }

            return new LeafSizeInfo(
                    outputSymbols,
                    fixedSizes,
                    varSymbols,
                    varAvgRowSize,
                    varNullsFraction,
                    varNdv,
                    varIsSinglePointRange,
                    varIsUnknown,
                    maxDynamicThreshold,
                    symbolToIndex,
                    varSymbolToVarIndex);
        }
    }

    private static final class LazyJoinStats
    {
        final double outputRowCount;
        final double crossJoinRowCount;
        final double equiJoinRowCount;
        final boolean hasFilter;
        final PlanNodeStatsEstimate leftStats;
        final PlanNodeStatsEstimate rightStats;
        final Map<Symbol, SymbolStatsEstimate> overrides;
        final Set<Symbol> droppedSymbols;
        final List<Symbol> leftOutputSymbols;
        final List<Symbol> rightOutputSymbols;
        final List<Symbol> outputSymbols;
        final int depth;
        final int leafCount;
        final boolean hasVarWidthOverride;
        final boolean hasDroppedSymbols;
        final double minLevelRowCount;
        @Nullable
        List<Symbol> cachedFlippedOutputSymbols;

        LazyJoinStats(
                double outputRowCount,
                double crossJoinRowCount,
                double equiJoinRowCount,
                boolean hasFilter,
                PlanNodeStatsEstimate leftStats,
                PlanNodeStatsEstimate rightStats,
                Map<Symbol, SymbolStatsEstimate> overrides,
                Set<Symbol> droppedSymbols,
                List<Symbol> leftOutputSymbols,
                List<Symbol> rightOutputSymbols,
                List<Symbol> outputSymbols)
        {
            this.outputRowCount = outputRowCount;
            this.crossJoinRowCount = crossJoinRowCount;
            this.equiJoinRowCount = equiJoinRowCount;
            this.hasFilter = hasFilter;
            this.leftStats = leftStats;
            this.rightStats = rightStats;
            this.overrides = overrides;
            this.droppedSymbols = droppedSymbols;
            this.leftOutputSymbols = leftOutputSymbols;
            this.rightOutputSymbols = rightOutputSymbols;
            this.outputSymbols = outputSymbols;
            this.depth = Math.max(leftStats.lazyDepth(), rightStats.lazyDepth()) + 1;
            this.leafCount = leftStats.lazyLeafCount() + rightStats.lazyLeafCount();

            boolean varOverride = (leftStats.lazyJoinStats != null && leftStats.lazyJoinStats.hasVarWidthOverride)
                    || (rightStats.lazyJoinStats != null && rightStats.lazyJoinStats.hasVarWidthOverride);
            if (!varOverride) {
                for (Symbol symbol : overrides.keySet()) {
                    if (!(symbol.type() instanceof FixedWidthType)) {
                        varOverride = true;
                        break;
                    }
                }
            }
            this.hasVarWidthOverride = varOverride;
            this.hasDroppedSymbols = !droppedSymbols.isEmpty()
                    || (leftStats.lazyJoinStats != null && leftStats.lazyJoinStats.hasDroppedSymbols)
                    || (rightStats.lazyJoinStats != null && rightStats.lazyJoinStats.hasDroppedSymbols);
            double minRow = Math.min(crossJoinRowCount, Math.min(equiJoinRowCount, outputRowCount));
            this.minLevelRowCount = minRow;
        }

        boolean matchesFlippedOutputSymbols(List<Symbol> symbols)
        {
            if (symbols == cachedFlippedOutputSymbols) {
                return true;
            }
            int leftSize = leftOutputSymbols.size();
            int rightSize = rightOutputSymbols.size();
            if (symbols.size() != leftSize + rightSize) {
                return false;
            }
            for (int i = 0; i < rightSize; i++) {
                if (!symbols.get(i).equals(rightOutputSymbols.get(i))) {
                    return false;
                }
            }
            for (int i = 0; i < leftSize; i++) {
                if (!symbols.get(rightSize + i).equals(leftOutputSymbols.get(i))) {
                    return false;
                }
            }
            this.cachedFlippedOutputSymbols = symbols;
            return true;
        }

        @Nullable
        SymbolStatsEstimate findSymbolStatistics(Symbol symbol)
        {
            if (outputRowCount == 0.0) {
                if (leftOutputSymbols.contains(symbol) || rightOutputSymbols.contains(symbol)) {
                    return SymbolStatsEstimate.zero();
                }
                return null;
            }
            if (!droppedSymbols.isEmpty() && droppedSymbols.contains(symbol)) {
                return null;
            }
            SymbolStatsEstimate override = overrides.get(symbol);
            if (override != null) {
                return override.isUnknown() ? null : override;
            }
            SymbolStatsEstimate base = leftStats.findSymbolStatistics(symbol);
            if (base == null) {
                base = rightStats.findSymbolStatistics(symbol);
            }
            if (base == null || base.isUnknown()) {
                return null;
            }
            SymbolStatsEstimate normalized = applyJoinLevelNormalization(symbol, base);
            return normalized.isUnknown() ? null : normalized;
        }

        private SymbolStatsEstimate applyJoinLevelNormalization(Symbol symbol, SymbolStatsEstimate base)
        {
            // Match the exact normalization pipeline of JoinStatsRule + SimpleStatsRule:
            // 1. crossJoinStats normalization at crossJoinRowCount
            SymbolStatsEstimate current = normalizeSymbolStats(symbol, base, crossJoinRowCount);
            // 2. filterByEquiJoinClauses normalization at equiJoinRowCount
            current = normalizeSymbolStats(symbol, current, equiJoinRowCount);
            // 3. filterStatsCalculator normalization at outputRowCount (if filter present)
            if (hasFilter) {
                current = normalizeSymbolStats(symbol, current, outputRowCount);
            }
            // 4. SimpleStatsRule final normalization at outputRowCount
            current = normalizeSymbolStats(symbol, current, outputRowCount);
            return current;
        }

        Map<Symbol, SymbolStatsEstimate> materialize()
        {
            if (outputRowCount == 0.0) {
                ImmutableMap.Builder<Symbol, SymbolStatsEstimate> builder = ImmutableMap.builderWithExpectedSize(outputSymbols.size());
                for (int i = 0; i < outputSymbols.size(); i++) {
                    builder.put(outputSymbols.get(i), SymbolStatsEstimate.zero());
                }
                return builder.buildOrThrow();
            }
            ImmutableMap.Builder<Symbol, SymbolStatsEstimate> builder = ImmutableMap.builderWithExpectedSize(outputSymbols.size());
            for (int i = 0; i < outputSymbols.size(); i++) {
                Symbol symbol = outputSymbols.get(i);
                SymbolStatsEstimate stats = findSymbolStatistics(symbol);
                if (stats != null && !stats.isUnknown()) {
                    builder.put(symbol, stats);
                }
            }
            return builder.buildOrThrow();
        }

        double computeOutputSizeInBytes(double rootOutputRowCount, boolean flipped)
        {
            double[] kahan = new double[3];
            LazyJoinStats[] path = new LazyJoinStats[depth];
            walkOutputSize(
                    rootOutputRowCount,
                    flipped,
                    path,
                    0,
                    Double.POSITIVE_INFINITY,
                    kahan);
            double finalSum = kahan[0] - kahan[1];
            if (isNaN(finalSum) && isInfinite(kahan[2])) {
                return kahan[2];
            }
            return finalSum;
        }

        private void walkOutputSize(
                double rootOutputRowCount,
                boolean flipped,
                LazyJoinStats[] path,
                int pathLen,
                double minRowCountOnPath,
                double[] kahan)
        {
            path[pathLen] = this;
            int nextPathLen = pathLen + 1;
            double nextMinRowCount = Math.min(minRowCountOnPath, this.minLevelRowCount);

            PlanNodeStatsEstimate firstStats = flipped ? rightStats : leftStats;
            List<Symbol> firstSymbols = flipped ? rightOutputSymbols : leftOutputSymbols;
            PlanNodeStatsEstimate secondStats = flipped ? leftStats : rightStats;
            List<Symbol> secondSymbols = flipped ? leftOutputSymbols : rightOutputSymbols;

            walkChild(firstStats, firstSymbols, rootOutputRowCount, path, nextPathLen, nextMinRowCount, kahan);
            walkChild(secondStats, secondSymbols, rootOutputRowCount, path, nextPathLen, nextMinRowCount, kahan);
        }

        private void walkChild(
                PlanNodeStatsEstimate childStats,
                List<Symbol> childOutputSymbols,
                double rootOutputRowCount,
                LazyJoinStats[] path,
                int pathLen,
                double minRowCountOnPath,
                double[] kahan)
        {
            LazyJoinStats childLazy = childStats.lazyJoinStats;
            if (childLazy != null) {
                if (childOutputSymbols == childLazy.outputSymbols) {
                    childLazy.walkOutputSize(rootOutputRowCount, false, path, pathLen, minRowCountOnPath, kahan);
                    return;
                }
                if (childLazy.matchesFlippedOutputSymbols(childOutputSymbols)) {
                    childLazy.walkOutputSize(rootOutputRowCount, true, path, pathLen, minRowCountOnPath, kahan);
                    return;
                }
                // Child output symbols were pruned or reordered relative to childLazy
                if (childLazy.hasDroppedSymbols || childOutputSymbols.size() < childLazy.outputSymbols.size()) {
                    // Walk childLazy while respecting droppedSymbols on path
                    if (isOrderedSubset(childLazy.outputSymbols, childOutputSymbols)) {
                        childLazy.walkOutputSize(rootOutputRowCount, false, path, pathLen, minRowCountOnPath, kahan);
                        return;
                    }
                    if (isOrderedSubsetOfPair(childLazy.rightOutputSymbols, childLazy.leftOutputSymbols, childOutputSymbols)) {
                        childLazy.walkOutputSize(rootOutputRowCount, true, path, pathLen, minRowCountOnPath, kahan);
                        return;
                    }
                }
                accumulateDirectly(childOutputSymbols, rootOutputRowCount, path, pathLen, kahan);
                return;
            }

            // Leaf eager PlanNodeStatsEstimate
            LeafSizeInfo leaf = childStats.getLeafSizeInfo(childOutputSymbols);
            accumulateLeaf(leaf, rootOutputRowCount, path, pathLen, minRowCountOnPath, kahan);
        }

        private static void accumulateLeaf(
                LeafSizeInfo leaf,
                double rootOutputRowCount,
                LazyJoinStats[] path,
                int pathLen,
                double minRowCountOnPath,
                double[] kahan)
        {
            double sum = kahan[0];
            double compensation = kahan[1];
            double simpleSum = kahan[2];

            LazyJoinStats root = path[0];
            boolean mayNormalizeVarWidth = minRowCountOnPath < leaf.maxDynamicThreshold;

            // Pre-resolve dropped symbol indices for this leaf in O(|dropped|) instead of per-column HashSet probes
            int singleDroppedIdx = -1;
            BitSet droppedIndices = null;
            if (root.hasDroppedSymbols) {
                for (int p = 0; p < pathLen; p++) {
                    Set<Symbol> dropped = path[p].droppedSymbols;
                    if (dropped.isEmpty()) {
                        continue;
                    }
                    for (Symbol sym : dropped) {
                        Integer idx = leaf.symbolToIndex.get(sym);
                        if (idx != null) {
                            int i = idx;
                            if (droppedIndices != null) {
                                droppedIndices.set(i);
                            }
                            else if (singleDroppedIdx == -1 || singleDroppedIdx == i) {
                                singleDroppedIdx = i;
                            }
                            else {
                                droppedIndices = new BitSet(leaf.fixedSizes.length);
                                droppedIndices.set(singleDroppedIdx);
                                droppedIndices.set(i);
                                singleDroppedIdx = -2;
                            }
                        }
                    }
                }
            }
            boolean leafHasDropped = singleDroppedIdx != -1;

            // Pre-check whether any var-width override on the path actually belongs to this leaf
            boolean leafHasVarOverride = false;
            if (root.hasVarWidthOverride && !leaf.varSymbolToVarIndex.isEmpty()) {
                for (int p = 0; p < pathLen && !leafHasVarOverride; p++) {
                    for (Symbol sym : path[p].overrides.keySet()) {
                        if (leaf.varSymbolToVarIndex.containsKey(sym)) {
                            leafHasVarOverride = true;
                            break;
                        }
                    }
                }
            }

            int[] fixedSizes = leaf.fixedSizes;
            double[] varAvgRowSize = leaf.varAvgRowSize;
            double[] varNullsFraction = leaf.varNullsFraction;

            if (!leafHasDropped && !leafHasVarOverride && !mayNormalizeVarWidth) {
                int vIdx = 0;
                for (int i = 0; i < fixedSizes.length; i++) {
                    int fs = fixedSizes[i];
                    double value;
                    if (fs >= 0) {
                        value = rootOutputRowCount + rootOutputRowCount * fs;
                    }
                    else {
                        double nf = varNullsFraction[vIdx];
                        double effectiveNf = isNaN(nf) ? 0.0 : nf;
                        double nonNullRows = rootOutputRowCount * (1.0 - effectiveNf);
                        value = (rootOutputRowCount + nonNullRows * varAvgRowSize[vIdx]) + rootOutputRowCount * Integer.BYTES;
                        vIdx++;
                    }
                    double tmp = value - compensation;
                    double velvel = sum + tmp;
                    compensation = (velvel - sum) - tmp;
                    sum = velvel;
                    simpleSum += value;
                }
            }
            else {
                Symbol[] varSymbols = leaf.varSymbols;
                double[] varNdv = leaf.varNdv;
                boolean[] varIsSinglePoint = leaf.varIsSinglePointRange;
                boolean[] varIsUnknown = leaf.varIsUnknown;
                double[] state = null;

                int vIdx = 0;
                for (int i = 0; i < fixedSizes.length; i++) {
                    int fs = fixedSizes[i];
                    if (leafHasDropped && (i == singleDroppedIdx || (droppedIndices != null && droppedIndices.get(i)))) {
                        if (fs < 0) {
                            vIdx++;
                        }
                        continue;
                    }
                    double value;
                    if (fs >= 0) {
                        value = rootOutputRowCount + rootOutputRowCount * fs;
                    }
                    else {
                        double avg = varAvgRowSize[vIdx];
                        double nf = varNullsFraction[vIdx];
                        double ndv = varNdv[vIdx];
                        boolean isSinglePoint = varIsSinglePoint[vIdx];
                        boolean isUnknown = varIsUnknown[vIdx];
                        int startLevel = pathLen - 1;

                        if (leafHasVarOverride) {
                            Symbol sym = varSymbols[vIdx];
                            for (int level = 0; level < pathLen; level++) {
                                SymbolStatsEstimate override = path[level].overrides.get(sym);
                                if (override != null) {
                                    avg = firstNonNaN(override.getAverageRowSize(), DEFAULT_DATA_SIZE_PER_COLUMN);
                                    nf = override.getNullsFraction();
                                    ndv = override.getDistinctValuesCount();
                                    isUnknown = override.isUnknown();
                                    isSinglePoint = !isUnknown && override.statisticRange().length() == 0.0;
                                    startLevel = level - 1;
                                    break;
                                }
                            }
                        }

                        if (!isUnknown && startLevel >= 0 && !isNaN(ndv)) {
                            boolean needsNorm = isSinglePoint
                                    || ndv == 0.0
                                    || (!isNaN(nf) && nf > 0.0 && ndv > minRowCountOnPath * (1.0 - nf));
                            if (needsNorm) {
                                if (state == null) {
                                    state = new double[2];
                                }
                                state[0] = ndv;
                                state[1] = nf;
                                boolean zeroed = normalizeVarWidthAlongPath(state, isSinglePoint, path, startLevel);
                                if (zeroed) {
                                    avg = 0.0;
                                    nf = 1.0;
                                }
                                else {
                                    nf = state[1];
                                }
                            }
                        }

                        double effectiveNf = isNaN(nf) ? 0.0 : nf;
                        double nonNullRows = rootOutputRowCount * (1.0 - effectiveNf);
                        value = (rootOutputRowCount + nonNullRows * avg) + rootOutputRowCount * Integer.BYTES;
                        vIdx++;
                    }
                    double tmp = value - compensation;
                    double velvel = sum + tmp;
                    compensation = (velvel - sum) - tmp;
                    sum = velvel;
                    simpleSum += value;
                }
            }

            kahan[0] = sum;
            kahan[1] = compensation;
            kahan[2] = simpleSum;
        }

        private static void accumulateDirectly(
                List<Symbol> symbols,
                double rootOutputRowCount,
                LazyJoinStats[] path,
                int pathLen,
                double[] kahan)
        {
            LazyJoinStats root = path[0];
            double sum = kahan[0];
            double compensation = kahan[1];
            double simpleSum = kahan[2];

            for (int i = 0; i < symbols.size(); i++) {
                Symbol symbol = symbols.get(i);
                if (root.hasDroppedSymbols && isDroppedOnPath(symbol, path, pathLen)) {
                    continue;
                }
                double value;
                Type type = symbol.type();
                if (type instanceof FixedWidthType fixedType) {
                    value = rootOutputRowCount + rootOutputRowCount * fixedType.getFixedSize();
                }
                else {
                    SymbolStatsEstimate stats = root.findSymbolStatistics(symbol);
                    if (stats == null) {
                        stats = SymbolStatsEstimate.unknown();
                    }
                    double avg = firstNonNaN(stats.getAverageRowSize(), DEFAULT_DATA_SIZE_PER_COLUMN);
                    double nf = firstNonNaN(stats.getNullsFraction(), 0.0);
                    double nonNullRows = rootOutputRowCount * (1.0 - nf);
                    value = (rootOutputRowCount + nonNullRows * avg) + rootOutputRowCount * Integer.BYTES;
                }
                double tmp = value - compensation;
                double velvel = sum + tmp;
                compensation = (velvel - sum) - tmp;
                sum = velvel;
                simpleSum += value;
            }

            kahan[0] = sum;
            kahan[1] = compensation;
            kahan[2] = simpleSum;
        }

        private static boolean isDroppedOnPath(Symbol symbol, LazyJoinStats[] path, int pathLen)
        {
            for (int i = 0; i < pathLen; i++) {
                if (!path[i].droppedSymbols.isEmpty() && path[i].droppedSymbols.contains(symbol)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Applies exact StatsNormalizer normalization steps for a non-discrete (variable-width)
         * symbol from {@code path[startLevel]} up to {@code path[0]}.
         * Returns {@code true} if the symbol became {@link SymbolStatsEstimate#zero()}.
         */
        private static boolean normalizeVarWidthAlongPath(double[] state, boolean isSinglePointRange, LazyJoinStats[] path, int startLevel)
        {
            double ndv = state[0];
            double nf = state[1];
            double maxByLowHigh = isSinglePointRange ? 1.0 : NaN;

            for (int level = startLevel; level >= 0; level--) {
                LazyJoinStats node = path[level];
                // 1. crossJoinRowCount
                double rowCount = node.crossJoinRowCount;
                if (rowCount == 0.0) {
                    return true;
                }
                if (ndv > maxByLowHigh) {
                    ndv = maxByLowHigh;
                }
                if (ndv > rowCount) {
                    ndv = rowCount;
                }
                double nonNull = rowCount * (1.0 - nf);
                if (ndv > nonNull) {
                    double diff = ndv - nonNull;
                    ndv -= diff / 2;
                    nonNull += diff / 2;
                    nf = 1.0 - nonNull / rowCount;
                }
                if (ndv == 0.0) {
                    return true;
                }

                // 2. equiJoinRowCount
                rowCount = node.equiJoinRowCount;
                if (rowCount == 0.0) {
                    return true;
                }
                if (ndv > maxByLowHigh) {
                    ndv = maxByLowHigh;
                }
                if (ndv > rowCount) {
                    ndv = rowCount;
                }
                nonNull = rowCount * (1.0 - nf);
                if (ndv > nonNull) {
                    double diff = ndv - nonNull;
                    ndv -= diff / 2;
                    nonNull += diff / 2;
                    nf = 1.0 - nonNull / rowCount;
                }
                if (ndv == 0.0) {
                    return true;
                }

                // 3. filterStatsCalculator (if filter)
                if (node.hasFilter) {
                    rowCount = node.outputRowCount;
                    if (rowCount == 0.0) {
                        return true;
                    }
                    if (ndv > maxByLowHigh) {
                        ndv = maxByLowHigh;
                    }
                    if (ndv > rowCount) {
                        ndv = rowCount;
                    }
                    nonNull = rowCount * (1.0 - nf);
                    if (ndv > nonNull) {
                        double diff = ndv - nonNull;
                        ndv -= diff / 2;
                        nonNull += diff / 2;
                        nf = 1.0 - nonNull / rowCount;
                    }
                    if (ndv == 0.0) {
                        return true;
                    }
                }

                // 4. SimpleStatsRule
                rowCount = node.outputRowCount;
                if (rowCount == 0.0) {
                    return true;
                }
                if (ndv > maxByLowHigh) {
                    ndv = maxByLowHigh;
                }
                if (ndv > rowCount) {
                    ndv = rowCount;
                }
                nonNull = rowCount * (1.0 - nf);
                if (ndv > nonNull) {
                    double diff = ndv - nonNull;
                    ndv -= diff / 2;
                    nonNull += diff / 2;
                    nf = 1.0 - nonNull / rowCount;
                }
                if (ndv == 0.0) {
                    return true;
                }
            }
            state[0] = ndv;
            state[1] = nf;
            return false;
        }

        private static boolean isOrderedSubset(List<Symbol> superset, List<Symbol> subset)
        {
            int subSize = subset.size();
            int superSize = superset.size();
            if (subSize > superSize) {
                return false;
            }
            int i = 0;
            for (int j = 0; j < superSize && i < subSize; j++) {
                if (superset.get(j).equals(subset.get(i))) {
                    i++;
                }
            }
            return i == subSize;
        }

        private static boolean isOrderedSubsetOfPair(List<Symbol> first, List<Symbol> second, List<Symbol> subset)
        {
            int subSize = subset.size();
            if (subSize > first.size() + second.size()) {
                return false;
            }
            int i = 0;
            for (int j = 0; j < first.size() && i < subSize; j++) {
                if (first.get(j).equals(subset.get(i))) {
                    i++;
                }
            }
            for (int j = 0; j < second.size() && i < subSize; j++) {
                if (second.get(j).equals(subset.get(i))) {
                    i++;
                }
            }
            return i == subSize;
        }
    }
}
