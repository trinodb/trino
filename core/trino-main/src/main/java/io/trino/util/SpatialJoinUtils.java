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

import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.planner.DeterminismEvaluator;

import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.StandardTypes.GEOMETRY;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;

public final class SpatialJoinUtils
{
    public static final String ST_CONTAINS = "st_contains";
    public static final String ST_WITHIN = "st_within";
    public static final String ST_INTERSECTS = "st_intersects";
    public static final String ST_DISTANCE = "st_distance";

    private SpatialJoinUtils() {}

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
