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
package io.trino.sql.ir.optimizer.rule;

import io.trino.Session;
import io.trino.metadata.OperatorNotFoundException;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.RowType.Field;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Cast.Kind;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.IrExpressions.cast;
import static java.util.Objects.requireNonNull;

/// Collapse stacked casts when the inner cast is a type-only coercion that does not alter
/// type metadata observed by the outer cast. E.g.,
/// - `Cast(Cast(x::varchar(5), varchar(20), REINTERPRET), bigint) -> Cast(x, bigint)`
/// - `Cast(Cast(x::varchar(5), varchar(20), REINTERPRET), varchar(10)) -> Cast(x, varchar(10), REINTERPRET)`
/// - `Cast(Cast(x::varchar(5), varchar(20), REINTERPRET), varchar(5)) -> x`
///
/// A `REINTERPRET` cast preserves the physical representation, but some `REINTERPRET` casts
/// still change metadata that an outer cast observes — for example, `ROW` field names affect
/// `CAST(... AS JSON)` / `CAST(... AS VARIANT)`, and interval qualifiers or fractional-seconds
/// precision affect `CAST(... AS VARCHAR)`. Those inner casts are left intact.
///
/// The collapsed cast's [Kind] is recomputed from `inner.type()` to `targetType` so it stays
/// consistent with `TypeValidator` (e.g. `varchar(5) -> varchar(20) [REINTERPRET] -> varchar(10) [CONVERT]`
/// collapses to `varchar(5) -> varchar(10) [REINTERPRET]`).
public class SimplifyStackedCast
        implements IrOptimizerRule
{
    private final PlannerContext plannerContext;

    public SimplifyStackedCast(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Cast(Cast(Expression inner, Type intermediateType, Kind innerKind), Type targetType, Kind _))) {
            return Optional.empty();
        }

        if (innerKind != REINTERPRET || !preservesCastSemantics(inner.type(), intermediateType)) {
            return Optional.empty();
        }

        if (inner.type().equals(targetType)) {
            return Optional.of(inner);
        }

        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
        try {
            plannerContext.getMetadata().getCoercion(charVarcharCoercion, inner.type(), targetType);
        }
        catch (OperatorNotFoundException e) {
            return Optional.empty();
        }

        return Optional.of(cast(plannerContext.getTypeManager(), charVarcharCoercion, inner, targetType));
    }

    /// Whether a `REINTERPRET` cast from `source` to `intermediate` leaves all cast-observable
    /// type metadata unchanged.
    private static boolean preservesCastSemantics(Type source, Type intermediate)
    {
        if (source.equals(intermediate)) {
            return true;
        }
        if (source instanceof VarcharType && intermediate instanceof VarcharType) {
            return true;
        }
        if (source instanceof DecimalType && intermediate instanceof DecimalType) {
            // REINTERPRET already guarantees the same short/long subtype, same scale, and sourcePrecision <= intermediatePrecision
            return true;
        }
        if (source instanceof IntervalYearMonthType sourceInterval && intermediate instanceof IntervalYearMonthType intermediateInterval) {
            // Widening only leading precision does not affect CAST(... AS VARCHAR) or other casts
            return sourceInterval.getStartField() == intermediateInterval.getStartField() &&
                    sourceInterval.getEndField() == intermediateInterval.getEndField();
        }
        if (source instanceof IntervalDayTimeType sourceInterval && intermediate instanceof IntervalDayTimeType intermediateInterval) {
            // Widening only leading precision does not affect CAST(... AS VARCHAR) or other casts
            return sourceInterval.getStartField() == intermediateInterval.getStartField() &&
                    sourceInterval.getEndField() == intermediateInterval.getEndField() &&
                    sourceInterval.getFractionalPrecision() == intermediateInterval.getFractionalPrecision();
        }
        if (source instanceof RowType sourceRow && intermediate instanceof RowType intermediateRow) {
            List<Field> sourceFields = sourceRow.getFields();
            List<Field> intermediateFields = intermediateRow.getFields();
            if (sourceFields.size() != intermediateFields.size()) {
                return false;
            }
            for (int i = 0; i < sourceFields.size(); i++) {
                if (!sourceFields.get(i).getName().equals(intermediateFields.get(i).getName()) ||
                        !preservesCastSemantics(sourceFields.get(i).getType(), intermediateFields.get(i).getType())) {
                    return false;
                }
            }
            return true;
        }
        if (source instanceof ArrayType sourceArray && intermediate instanceof ArrayType intermediateArray) {
            return preservesCastSemantics(sourceArray.getElementType(), intermediateArray.getElementType());
        }
        if (source instanceof MapType sourceMap && intermediate instanceof MapType intermediateMap) {
            return preservesCastSemantics(sourceMap.getKeyType(), intermediateMap.getKeyType()) &&
                    preservesCastSemantics(sourceMap.getValueType(), intermediateMap.getValueType());
        }
        return false;
    }
}
