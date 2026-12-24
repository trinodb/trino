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
package io.trino.util;

import com.google.common.collect.ImmutableMap;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SpatialJoinNode;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.StandardTypes.GEOMETRY;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.ExpressionNodeInliner.replaceExpression;
import static java.util.Objects.requireNonNull;

public final class SpatialJoinUtils
{
    private static final String ST_CONTAINS = "st_contains";
    private static final String ST_WITHIN = "st_within";
    private static final String ST_INTERSECTS = "st_intersects";
    private static final String ST_DISTANCE = "st_distance";

    private SpatialJoinUtils() {}

    /**
     * The spatial relationship a spatial join evaluates with its spatial index: the probe and build
     * geometry symbols, the radius of an {@code ST_Distance} comparison (a build-side symbol or a
     * constant), the predicate between the geometries, and the residual filter left after removing
     * the relationship from the join filter.
     */
    public record SpatialRelationship(
            Symbol probeSymbol,
            Symbol buildSymbol,
            Optional<Symbol> radiusSymbol,
            OptionalDouble constantRadius,
            SpatialPredicate predicate,
            Optional<Expression> filter)
    {
        public SpatialRelationship
        {
            requireNonNull(probeSymbol, "probeSymbol is null");
            requireNonNull(buildSymbol, "buildSymbol is null");
            requireNonNull(radiusSymbol, "radiusSymbol is null");
            requireNonNull(constantRadius, "constantRadius is null");
            requireNonNull(predicate, "predicate is null");
            requireNonNull(filter, "filter is null");
        }
    }

    /**
     * Finds the spatial relationship of a spatial join. Tries the supported spatial functions
     * first and then the supported {@code ST_Distance} comparisons, in conjunct order, and returns
     * the first whose geometry arguments are one probe symbol and one build symbol. A distance
     * radius must be a constant or a build symbol. Returns empty when no conjunct qualifies.
     */
    public static Optional<SpatialRelationship> findSpatialRelationship(SpatialJoinNode node)
    {
        Expression filterExpression = node.getFilter();
        List<Call> spatialFunctions = extractSupportedSpatialFunctions(filterExpression);
        for (Call spatialFunction : spatialFunctions) {
            Optional<SpatialRelationship> relationship = trySpatialRelationship(node, removeExpressionFromFilter(filterExpression, spatialFunction), spatialFunction, Optional.empty(), Optional.empty());
            if (relationship.isPresent()) {
                return relationship;
            }
        }

        List<Call> spatialComparisons = extractSupportedSpatialComparisons(filterExpression);
        for (Call spatialComparison : spatialComparisons) {
            Comparison comparison = matchComparison(spatialComparison);
            // ExtractSpatialJoins canonicalizes these into ST_Distance(a, b) <= r, with the ST_Distance call on the left
            if ((comparison instanceof Comparison.LessThan || comparison instanceof Comparison.LessThanOrEqual)
                    && comparison.left() instanceof Call spatialFunction) {
                Expression radius = comparison.right();
                if ((radius instanceof Reference && getSymbolReferences(node.getRight().getOutputSymbols()).contains(radius)) || radius instanceof Constant) {
                    Optional<SpatialRelationship> relationship = trySpatialRelationship(node, removeExpressionFromFilter(filterExpression, spatialComparison), spatialFunction, Optional.of(radius), Optional.of(comparison.operator()));
                    if (relationship.isPresent()) {
                        return relationship;
                    }
                }
            }
        }

        return Optional.empty();
    }

    private static Optional<SpatialRelationship> trySpatialRelationship(
            SpatialJoinNode node,
            Optional<Expression> filterExpression,
            Call spatialFunction,
            Optional<Expression> radius,
            Optional<ComparisonOperator> comparisonOperator)
    {
        List<Expression> arguments = spatialFunction.arguments();
        verify(arguments.size() == 2);

        if (!(arguments.get(0) instanceof Reference firstSymbol) || !(arguments.get(1) instanceof Reference secondSymbol)) {
            return Optional.empty();
        }

        PlanNode probeNode = node.getLeft();
        Set<Reference> probeSymbols = getSymbolReferences(probeNode.getOutputSymbols());

        PlanNode buildNode = node.getRight();
        Set<Reference> buildSymbols = getSymbolReferences(buildNode.getOutputSymbols());

        Optional<Symbol> radiusSymbol = Optional.empty();
        OptionalDouble constantRadius = OptionalDouble.empty();
        if (radius.isPresent()) {
            Expression expression = radius.get();
            if (expression instanceof Reference reference) {
                radiusSymbol = Optional.of(Symbol.from(reference));
            }
            else if (expression instanceof Constant constant) {
                constantRadius = OptionalDouble.of((Double) constant.value());
            }
            else {
                throw new IllegalArgumentException("Unexpected expression for radius: " + expression);
            }
        }

        if (probeSymbols.contains(firstSymbol) && buildSymbols.contains(secondSymbol)) {
            return Optional.of(new SpatialRelationship(
                    Symbol.from(firstSymbol),
                    Symbol.from(secondSymbol),
                    radiusSymbol,
                    constantRadius,
                    spatialTest(spatialFunction, true, comparisonOperator),
                    filterExpression));
        }
        if (probeSymbols.contains(secondSymbol) && buildSymbols.contains(firstSymbol)) {
            return Optional.of(new SpatialRelationship(
                    Symbol.from(secondSymbol),
                    Symbol.from(firstSymbol),
                    radiusSymbol,
                    constantRadius,
                    spatialTest(spatialFunction, false, comparisonOperator),
                    filterExpression));
        }
        return Optional.empty();
    }

    private static Optional<Expression> removeExpressionFromFilter(Expression filter, Expression expression)
    {
        Expression updatedJoinFilter = replaceExpression(filter, ImmutableMap.of(expression, TRUE));
        return updatedJoinFilter.equals(TRUE) ? Optional.empty() : Optional.of(updatedJoinFilter);
    }

    private static SpatialPredicate spatialTest(Call call, boolean probeFirst, Optional<ComparisonOperator> comparisonOperator)
    {
        CatalogSchemaFunctionName functionName = call.function().name();
        if (functionName.equals(builtinFunctionName(ST_CONTAINS))) {
            return probeFirst ? SpatialPredicate.BUILD_WITHIN_PROBE : SpatialPredicate.BUILD_CONTAINS_PROBE;
        }
        if (functionName.equals(builtinFunctionName(ST_WITHIN))) {
            return probeFirst ? SpatialPredicate.BUILD_CONTAINS_PROBE : SpatialPredicate.BUILD_WITHIN_PROBE;
        }
        if (functionName.equals(builtinFunctionName(ST_INTERSECTS))) {
            return SpatialPredicate.INTERSECTS;
        }
        if (functionName.equals(builtinFunctionName(ST_DISTANCE))) {
            if (comparisonOperator.orElseThrow() == LESS_THAN) {
                if (probeFirst) {
                    return SpatialPredicate.DISTANCE_FROM_PROBE_LESS_THAN;
                }
                return SpatialPredicate.DISTANCE_FROM_BUILD_LESS_THAN;
            }
            if (comparisonOperator.get() == LESS_THAN_OR_EQUAL) {
                if (probeFirst) {
                    return SpatialPredicate.DISTANCE_FROM_PROBE_LESS_THAN_OR_EQUAL;
                }
                return SpatialPredicate.DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL;
            }
            throw new UnsupportedOperationException("Unsupported comparison operator: " + comparisonOperator.get());
        }
        throw new UnsupportedOperationException("Unsupported spatial function: " + functionName);
    }

    private static Set<Reference> getSymbolReferences(Collection<Symbol> symbols)
    {
        return symbols.stream().map(Symbol::toSymbolReference).collect(toImmutableSet());
    }

    /**
     * Returns a subset of conjuncts matching one of the following shapes:
     * - ST_Contains(...)
     * - ST_Within(...)
     * - ST_Intersects(...)
     * <p>
     * Skips non-deterministic conjuncts and functions whose arguments are not geometries.
     * Doesn't otherwise check the function arguments.
     */
    public static List<Call> extractSupportedSpatialFunctions(Expression filterExpression)
    {
        return extractConjuncts(filterExpression).stream()
                .filter(Call.class::isInstance)
                .map(Call.class::cast)
                .filter(SpatialJoinUtils::isSupportedSpatialFunction)
                .filter(DeterminismEvaluator::isDeterministic)
                .collect(toImmutableList());
    }

    private static boolean isSupportedSpatialFunction(Call call)
    {
        CatalogSchemaFunctionName functionName = call.function().name();
        boolean supportedFunction = functionName.equals(builtinFunctionName(ST_CONTAINS)) ||
                functionName.equals(builtinFunctionName(ST_WITHIN)) ||
                functionName.equals(builtinFunctionName(ST_INTERSECTS));
        return supportedFunction && hasGeometryArguments(call);
    }

    /**
     * Returns a subset of conjuncts matching one of the following shapes:
     * <ul>
     * <li>{@code ST_Distance(...) <= ...}</li>
     * <li>{@code ST_Distance(...) < ...}</li>
     * <li>{@code ... >= ST_Distance(...)}</li>
     * <li>{@code ... > ST_Distance(...)}</li>
     * </ul>
     * <p>
     * All four shapes are canonicalized to {@code LESS_THAN} / {@code LESS_THAN_OR_EQUAL} with the
     * {@code ST_Distance(...)} call on the left and the radius on the right (see
     * {@link IrExpressions#comparison}); the {@code >} / {@code >=} forms flip their operands onto
     * {@code <} / {@code <=}.
     * <p>
     * Skips non-deterministic conjuncts and distances whose arguments are not geometries.
     * Doesn't otherwise check the arguments of {@code ST_Distance} or the radius.
     */
    public static List<Call> extractSupportedSpatialComparisons(Expression filterExpression)
    {
        return extractConjuncts(filterExpression).stream()
                .filter(Call.class::isInstance)
                .map(Call.class::cast)
                .filter(SpatialJoinUtils::isSupportedSpatialComparison)
                .filter(DeterminismEvaluator::isDeterministic)
                .collect(toImmutableList());
    }

    private static boolean isSupportedSpatialComparison(Call expression)
    {
        return matchComparison(expression) instanceof Comparison comparison && isSupportedSpatialComparison(comparison);
    }

    private static boolean isSupportedSpatialComparison(Comparison comparison)
    {
        return switch (comparison.operator()) {
            // ST_Distance(...) < r and ST_Distance(...) <= r. The > / >= forms are canonicalized to this shape
            // with ST_Distance(...) on the left, so it is sufficient to check the left operand.
            case LESS_THAN, LESS_THAN_OR_EQUAL -> comparison.left() instanceof Call call && isSTDistance(call) && hasGeometryArguments(call);
            default -> false;
        };
    }

    private static boolean isSTDistance(Call call)
    {
        return call.function().name().equals(builtinFunctionName(ST_DISTANCE));
    }

    // The spatial index holds planar geometries, so a function of spherical geographies stays in the join filter
    private static boolean hasGeometryArguments(Call call)
    {
        return call.function().signature().getArgumentTypes().stream().allMatch(type -> type.getBaseName().equals(GEOMETRY));
    }
}
