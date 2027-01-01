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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.DomainTranslator.ExtractionResult;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isOptimizeTopNRanking;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.sql.planner.rewrite.PlanNodeRewrites.toTopNRankingType;
import static java.lang.Math.toIntExact;

/**
 * Stops ranking the rows of a partition as soon as the rest of the query cannot use their rank.
 */
final class RankingPushdown
{
    private static final CatalogSchemaFunctionName ROW_NUMBER_NAME = builtinFunctionName("row_number");

    private RankingPushdown() {}

    /**
     * Numbers the rows without a sort when their order does not matter.
     */
    static Optional<PlanNode> replaceWithRowNumber(WindowNode window)
    {
        if (window.getOrderingScheme().isPresent() || window.getWindowFunctions().size() != 1) {
            return Optional.empty();
        }
        BoundSignature signature = getOnlyElement(window.getWindowFunctions().values()).getResolvedFunction().signature();
        if (!signature.getArgumentTypes().isEmpty() || !signature.getName().equals(ROW_NUMBER_NAME)) {
            return Optional.empty();
        }
        return Optional.of(new RowNumberNode(
                window.getId(),
                window.getSource(),
                window.getPartitionBy(),
                false,
                getOnlyElement(window.getWindowFunctions().keySet()),
                Optional.empty()));
    }

    static Optional<PlanNode> pushFilter(FilterNode filter, NormalizationContext context)
    {
        // The projection only drops columns, so it can stay above the ranking
        Optional<ProjectNode> projection = Optional.empty();
        PlanNode source = filter.getSource();
        if (source instanceof ProjectNode project && project.isIdentity()) {
            projection = Optional.of(project);
            source = project.getSource();
        }

        Symbol rankingSymbol;
        switch (source) {
            case RowNumberNode rowNumber -> rankingSymbol = rowNumber.getRowNumberSymbol();
            case WindowNode window when canLimitRanking(window, context) -> rankingSymbol = getOnlyElement(window.getWindowFunctions().keySet());
            default -> {
                return Optional.empty();
            }
        }
        if (!source.getOutputSymbols().contains(rankingSymbol)) {
            return Optional.empty();
        }

        ExtractionResult extraction = DomainTranslator.getExtractionResult(context.plannerContext(), context.session(), filter.getPredicate());
        OptionalInt upperBound = extractUpperBound(extraction.tupleDomain(), rankingSymbol);
        if (upperBound.isEmpty()) {
            return Optional.empty();
        }
        if (upperBound.orElseThrow() <= 0) {
            return Optional.of(new ValuesNode(filter.getId(), filter.getOutputSymbols()));
        }

        int maxRank = upperBound.orElseThrow();
        PlanNode limited;
        if (source instanceof RowNumberNode rowNumber) {
            maxRank = Math.min(maxRank, rowNumber.getMaxRowCountPerPartition().orElse(maxRank));
            limited = limitRowNumber(rowNumber, maxRank, rowNumber.isOrderSensitive());
        }
        else {
            limited = limitRanking((WindowNode) source, maxRank);
        }

        Expression predicate = filter.getPredicate();
        if (containsAllRanks(extraction.tupleDomain(), rankingSymbol, maxRank)) {
            predicate = combineConjuncts(
                    extraction.remainingExpression(),
                    new DomainTranslator(context.metadata()).toPredicate(
                            getCharVarcharCoercion(context.session()),
                            extraction.tupleDomain().filter((symbol, _) -> !symbol.equals(rankingSymbol))));
        }
        if (limited == source && predicate.equals(filter.getPredicate())) {
            return Optional.empty();
        }

        PlanNode result = limited;
        if (projection.isPresent()) {
            result = projection.get().replaceChildren(ImmutableList.of(limited));
        }
        return Optional.of(predicate.equals(TRUE) ? result : new FilterNode(filter.getId(), result, predicate));
    }

    static Optional<PlanNode> pushLimit(LimitNode limit, NormalizationContext context)
    {
        if (limit.isWithTies() || limit.getCount() == 0 || limit.getCount() > Integer.MAX_VALUE) {
            return Optional.empty();
        }
        // The projection only drops columns, so it can stay above the ranking
        if (limit.getSource() instanceof ProjectNode project && project.isIdentity() && !limit.requiresPreSortedInputs()) {
            return pushLimit((LimitNode) limit.replaceChildren(ImmutableList.of(project.getSource())), context)
                    .map(limited -> project.replaceChildren(ImmutableList.of(limited)));
        }

        int count = toIntExact(limit.getCount());
        if (limit.getSource() instanceof RowNumberNode rowNumber) {
            RowNumberNode limited = limitRowNumber(
                    rowNumber,
                    Math.min(count, rowNumber.getMaxRowCountPerPartition().orElse(count)),
                    limit.requiresPreSortedInputs() || rowNumber.isOrderSensitive());
            if (limited.getPartitionBy().isEmpty()) {
                return Optional.of(limited);
            }
            return limited == rowNumber ? Optional.empty() : Optional.of(limit.replaceChildren(ImmutableList.of(limited)));
        }
        if (limit.getSource() instanceof WindowNode window && !limit.requiresPreSortedInputs() && canLimitRanking(window, context)) {
            TopNRankingNode limited = limitRanking(window, count);
            if (limited.getRankingType() == ROW_NUMBER && limited.getPartitionBy().isEmpty()) {
                return Optional.of(limited);
            }
            return Optional.of(limit.replaceChildren(ImmutableList.of(limited)));
        }
        return Optional.empty();
    }

    private static boolean canLimitRanking(WindowNode window, NormalizationContext context)
    {
        return window.getOrderingScheme().isPresent()
                && isOptimizeTopNRanking(context.session())
                && toTopNRankingType(window).isPresent();
    }

    private static RowNumberNode limitRowNumber(RowNumberNode rowNumber, int maxRowCountPerPartition, boolean orderSensitive)
    {
        if (rowNumber.getMaxRowCountPerPartition().equals(Optional.of(maxRowCountPerPartition)) && rowNumber.isOrderSensitive() == orderSensitive) {
            return rowNumber;
        }
        return new RowNumberNode(
                rowNumber.getId(),
                rowNumber.getSource(),
                rowNumber.getPartitionBy(),
                orderSensitive,
                rowNumber.getRowNumberSymbol(),
                Optional.of(maxRowCountPerPartition));
    }

    private static TopNRankingNode limitRanking(WindowNode window, int maxRank)
    {
        RankingType rankingType = toTopNRankingType(window).orElseThrow();
        return new TopNRankingNode(
                window.getId(),
                window.getSource(),
                window.getSpecification(),
                rankingType,
                getOnlyElement(window.getWindowFunctions().keySet()),
                maxRank,
                false);
    }

    private static boolean containsAllRanks(TupleDomain<Symbol> tupleDomain, Symbol rankingSymbol, long maxRank)
    {
        Domain domain = tupleDomain.getDomains().orElseThrow().get(rankingSymbol);
        return domain.getValues().contains(ValueSet.ofRanges(range(domain.getType(), 1L, true, maxRank, true)));
    }

    private static OptionalInt extractUpperBound(TupleDomain<Symbol> tupleDomain, Symbol rankingSymbol)
    {
        if (tupleDomain.isNone()) {
            return OptionalInt.empty();
        }
        Domain domain = tupleDomain.getDomains().orElseThrow().get(rankingSymbol);
        if (domain == null || domain.getValues().isAll() || domain.getValues().isNone()) {
            return OptionalInt.empty();
        }
        Range span = domain.getValues().getRanges().getSpan();
        if (span.isHighUnbounded()) {
            return OptionalInt.empty();
        }
        verify(domain.getType().equals(BIGINT), "ranking is not a BIGINT: %s", domain.getType());
        long upperBound = (long) span.getHighBoundedValue();
        if (!span.isHighInclusive()) {
            upperBound--;
        }
        if (upperBound < Integer.MIN_VALUE || upperBound > Integer.MAX_VALUE) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(toIntExact(upperBound));
    }
}
