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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.NumberType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.TypeCoercion;
import jakarta.annotation.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.metadata.OperatorNameUtil.isOperatorName;
import static io.trino.metadata.OperatorNameUtil.unmangleOperator;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.DynamicFilters.isDynamicFilterFunction;
import static io.trino.sql.ir.Cast.Kind.CONVERT;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static io.trino.type.JsonType.JSON;
import static java.math.RoundingMode.HALF_UP;

public final class IrExpressions
{
    private IrExpressions() {}

    /// Creates a cast that coerces `expression` to `type`, classifying its [Cast.Kind]:
    /// [Cast.Kind#REINTERPRET] when the coercion is a no-op on the physical representation,
    /// [Cast.Kind#CONVERT] otherwise. Birth sites should build coercion casts through this method so
    /// the classification stays consistent with the plan type validator.
    public static Cast cast(TypeManager typeManager, CharVarcharCoercion charVarcharCoercion, Expression expression, Type type)
    {
        boolean typeOnly = new TypeCoercion(typeManager::getType, charVarcharCoercion).isTypeOnlyCoercion(expression.type(), type);
        return new Cast(expression, type, typeOnly ? REINTERPRET : CONVERT);
    }

    public static Constant constantNull(Type type)
    {
        return new Constant(type, null);
    }

    public static Call call(ResolvedFunction function, Expression... arguments)
    {
        return new Call(function, Arrays.asList(arguments));
    }

    public static Expression comparison(Metadata metadata, CharVarcharCoercion charVarcharCoercion, ComparisonOperator operator, Expression left, Expression right)
    {
        return switch (operator) {
            case EQUAL -> operatorCall(metadata, charVarcharCoercion, OperatorType.EQUAL, left, right);
            case NOT_EQUAL -> not(metadata, charVarcharCoercion, operatorCall(metadata, charVarcharCoercion, OperatorType.EQUAL, left, right));
            case LESS_THAN -> operatorCall(metadata, charVarcharCoercion, OperatorType.LESS_THAN, left, right);
            case LESS_THAN_OR_EQUAL -> operatorCall(metadata, charVarcharCoercion, OperatorType.LESS_THAN_OR_EQUAL, left, right);
            case GREATER_THAN -> operatorCall(metadata, charVarcharCoercion, OperatorType.LESS_THAN, right, left);
            case GREATER_THAN_OR_EQUAL -> operatorCall(metadata, charVarcharCoercion, OperatorType.LESS_THAN_OR_EQUAL, right, left);
            case IDENTICAL -> operatorCall(metadata, charVarcharCoercion, OperatorType.IDENTICAL, left, right);
        };
    }

    private static Call operatorCall(Metadata metadata, CharVarcharCoercion charVarcharCoercion, OperatorType operator, Expression left, Expression right)
    {
        return call(metadata.resolveOperator(charVarcharCoercion, operator, ImmutableList.of(left.type(), right.type())), left, right);
    }

    /// Whether the call is `at_timezone` over a `timestamp with time zone` value. `at_timezone` changes
    /// only the zone the value is rendered in, never its instant, so instant-based comparisons over it
    /// constrain the underlying value exactly as a direct comparison would. Restricted to
    /// `timestamp with time zone`: the `time with time zone` variant interacts with comparison
    /// semantics differently. Both the varchar-zone and interval-offset overloads qualify; the
    /// argument type check excludes any form that changes precision.
    public static boolean isAtTimeZone(Call call)
    {
        return call.function().name().equals(builtinFunctionName("at_timezone")) &&
                call.arguments().size() == 2 &&
                call.type() instanceof TimestampWithTimeZoneType &&
                call.arguments().getFirst().type().equals(call.type());
    }

    /// Decodes the canonical IR form of a comparison back into its operator and operands, or
    /// returns null when the expression is not a comparison. Recognizes the operator-function calls
    /// produced by {@link #comparison} as well as the `$not($operator$EQUAL(...))` form of `<>`.
    /// Because greater-than comparisons are canonicalized to `LessThan` / `LessThanOrEqual` with
    /// flipped operands, this never yields `GreaterThan` or `GreaterThanOrEqual`.
    @Nullable
    public static Comparison matchComparison(Expression expression)
    {
        if (!(expression instanceof Call call)) {
            return null;
        }

        List<Expression> arguments = call.arguments();
        if (call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME)) && arguments.size() == 1) {
            if (matchComparison(arguments.get(0)) instanceof Comparison.Equal(Expression left, Expression right)) {
                return new Comparison.NotEqual(left, right);
            }
            return null;
        }

        Optional<OperatorType> operatorType = operatorType(call.function());
        if (operatorType.isEmpty()) {
            return null;
        }
        return switch (operatorType.get()) {
            case EQUAL -> new Comparison.Equal(arguments.get(0), arguments.get(1));
            case LESS_THAN -> new Comparison.LessThan(arguments.get(0), arguments.get(1));
            case LESS_THAN_OR_EQUAL -> new Comparison.LessThanOrEqual(arguments.get(0), arguments.get(1));
            case IDENTICAL -> new Comparison.Identical(arguments.get(0), arguments.get(1));
            default -> null;
        };
    }

    private static Optional<OperatorType> operatorType(ResolvedFunction function)
    {
        CatalogSchemaFunctionName name = function.name();
        if (isBuiltinFunctionName(name) && isOperatorName(name.functionName())) {
            return Optional.of(unmangleOperator(name.functionName()));
        }
        return Optional.empty();
    }

    /// A comparison recovered by {@link #matchComparison}, modeled as one of the five canonical
    /// operators so callers can pattern-match on it — for example
    /// `matchComparison(e) instanceof Comparison.LessThan(Expression l, Expression r)` — with the
    /// compiler enforcing exhaustiveness. Greater-than forms never appear: they are canonicalized to
    /// flipped `LessThan` / `LessThanOrEqual`.
    public sealed interface Comparison
            permits Comparison.Equal,
                    Comparison.Identical,
                    Comparison.LessThan,
                    Comparison.LessThanOrEqual,
                    Comparison.NotEqual
    {
        ComparisonOperator operator();

        Expression left();

        Expression right();

        record Equal(Expression left, Expression right)
                implements Comparison
        {
            @Override
            public ComparisonOperator operator()
            {
                return ComparisonOperator.EQUAL;
            }
        }

        record NotEqual(Expression left, Expression right)
                implements Comparison
        {
            @Override
            public ComparisonOperator operator()
            {
                return ComparisonOperator.NOT_EQUAL;
            }
        }

        record LessThan(Expression left, Expression right)
                implements Comparison
        {
            @Override
            public ComparisonOperator operator()
            {
                return ComparisonOperator.LESS_THAN;
            }
        }

        record LessThanOrEqual(Expression left, Expression right)
                implements Comparison
        {
            @Override
            public ComparisonOperator operator()
            {
                return ComparisonOperator.LESS_THAN_OR_EQUAL;
            }
        }

        record Identical(Expression left, Expression right)
                implements Comparison
        {
            @Override
            public ComparisonOperator operator()
            {
                return ComparisonOperator.IDENTICAL;
            }
        }
    }

    /// Builds an expression that references `value` more than once while evaluating it exactly once. A
    /// trivial `value` (a reference or constant) is passed to `body` directly, keeping the result free of
    /// a wrapping [Let]; any other `value` is bound to a fresh symbol (named with `namePrefix`) and `body`
    /// receives a reference to that symbol, so the operand is evaluated a single time.
    public static Expression bindIfNecessary(SymbolAllocator allocator, String namePrefix, Expression value, Function<Expression, Expression> body)
    {
        if (value instanceof Reference || value instanceof Constant) {
            return body.apply(value);
        }
        Symbol bound = allocator.newSymbol(namePrefix, value.type());
        return new Let(bound, value, body.apply(bound.toSymbolReference()));
    }

    /// Lower a BETWEEN to `value >= min AND value <= max`, wrapping `value` in a [Let] when it is
    /// non-trivial so the operand is evaluated exactly once.
    public static Expression between(Metadata metadata, CharVarcharCoercion charVarcharCoercion, SymbolAllocator allocator, Expression value, Expression min, Expression max)
    {
        return bindIfNecessary(allocator, "between", value, operand -> new Logical(AND, ImmutableList.of(
                comparison(metadata, charVarcharCoercion, GREATER_THAN_OR_EQUAL, operand, min),
                comparison(metadata, charVarcharCoercion, LESS_THAN_OR_EQUAL, operand, max))));
    }

    /// Recognize a BETWEEN-shape as produced by [#between]. `between` builds `min <= value AND
    /// value <= max` (greater-than forms are canonicalized to flipped `LessThanOrEqual`), in either
    /// the trivial-value form or a `Let`-wrapped form binding `value` to a fresh symbol.
    @Nullable
    public static Between matchBetween(Expression expression)
    {
        if (expression instanceof Let(Symbol bound, Expression value, Expression body)) {
            // The bound symbol must not leak through min/max: a pattern consumer sees only the
            // extracted parts, where such a reference would be unbound.
            if (matchAndRange(body) instanceof Between bounds
                    && bounds.value() instanceof Reference ref && ref.name().equals(bound.name())
                    && !SymbolsExtractor.extractUnique(bounds.min()).contains(bound)
                    && !SymbolsExtractor.extractUnique(bounds.max()).contains(bound)) {
                return new Between(value, bounds.min(), bounds.max());
            }
            return null;
        }
        return matchAndRange(expression);
    }

    @Nullable
    private static Between matchAndRange(Expression expression)
    {
        if (!(expression instanceof Logical logical) || logical.operator() != AND || logical.terms().size() != 2) {
            return null;
        }
        Comparison first = matchComparison(logical.terms().get(0));
        Comparison second = matchComparison(logical.terms().get(1));
        if (first == null || second == null) {
            return null;
        }
        // Canonical shape is `min <= value AND value <= max`: both conjuncts are LessThanOrEqual
        // sharing the `value` operand. Collapsing the two independent evaluations of `value` into
        // the pattern's single occurrence is only sound when `value` is deterministic.
        if (first.operator() == LESS_THAN_OR_EQUAL && second.operator() == LESS_THAN_OR_EQUAL
                && first.right().equals(second.left()) && isDeterministic(first.right())) {
            return new Between(first.right(), first.left(), second.right());
        }
        return null;
    }

    /// View of a `value BETWEEN min AND max` predicate as produced by [#between].
    public record Between(Expression value, Expression min, Expression max) {}

    /// Lower a NULLIF to `if(first = second) then null else first`, wrapping `first` in a [Let]
    /// when it is non-trivial so the operand is evaluated exactly once. Defaults the comparison
    /// type to `first.type()` — see the overload below for the mixed-type case.
    public static Expression nullIf(Metadata metadata, TypeManager typeManager, CharVarcharCoercion charVarcharCoercion, SymbolAllocator allocator, Expression first, Expression second)
    {
        return nullIf(metadata, typeManager, charVarcharCoercion, allocator, first, second, first.type());
    }

    /// Same as [#nullIf(Metadata,TypeManager,CharVarcharCoercion,SymbolAllocator,Expression,Expression)] but performs the equality at
    /// `comparisonType`, casting `first` and `second` as needed. The returned value keeps
    /// `first`'s type, matching SQL `NULLIF` semantics; the cast is applied only for the
    /// comparison.
    public static Expression nullIf(Metadata metadata, TypeManager typeManager, CharVarcharCoercion charVarcharCoercion, SymbolAllocator allocator, Expression first, Expression second, Type comparisonType)
    {
        Expression secondForComparison = second.type().equals(comparisonType) ? second : cast(typeManager, charVarcharCoercion, second, comparisonType);
        return bindIfNecessary(allocator, "nullif", first, operand -> {
            Expression operandForComparison = first.type().equals(comparisonType) ? operand : cast(typeManager, charVarcharCoercion, operand, comparisonType);
            return ifExpression(
                    comparison(metadata, charVarcharCoercion, EQUAL, operandForComparison, secondForComparison),
                    constantNull(first.type()),
                    operand);
        });
    }

    /// Recognize a NULLIF-shape as produced by [#nullIf] in either the trivial-value form
    /// (`if(first = second) then null else first`) or the Let-wrapped form
    /// (`Let(s, first, if(s = second) then null else s)`).
    @Nullable
    public static NullIf matchNullIf(Expression expression)
    {
        if (expression instanceof Let(Symbol bound, Expression first, Expression body)) {
            // The bound symbol must not leak through second: a pattern consumer sees only the
            // extracted parts, where such a reference would be unbound.
            if (matchIfFirstEqualsSecond(body) instanceof NullIf match
                    && match.first() instanceof Reference ref && ref.name().equals(bound.name())
                    && !SymbolsExtractor.extractUnique(match.second()).contains(bound)) {
                return new NullIf(first, match.second());
            }
            return null;
        }
        return matchIfFirstEqualsSecond(expression);
    }

    @Nullable
    private static NullIf matchIfFirstEqualsSecond(Expression expression)
    {
        if (!(expression instanceof Case caseExpression) || caseExpression.whenClauses().size() != 1) {
            return null;
        }
        WhenClause when = caseExpression.whenClauses().get(0);
        if (!(matchComparison(when.operand()) instanceof Comparison.Equal(Expression left, Expression right))) {
            return null;
        }
        if (!isConstantNull(when.result())) {
            return null;
        }
        if (!caseExpression.defaultValue().equals(left)) {
            return null;
        }
        // The first operand occurs in both the condition and the default: collapsing the two
        // independent evaluations into the pattern's single occurrence is only sound when it is
        // deterministic.
        if (!isDeterministic(left)) {
            return null;
        }
        return new NullIf(left, right);
    }

    /// View of a `NULLIF(first, second)` predicate as produced by [#nullIf].
    public record NullIf(Expression first, Expression second) {}

    public static Expression ifExpression(Expression condition, Expression trueCase)
    {
        return new Case(ImmutableList.of(new WhenClause(condition, trueCase)), constantNull(trueCase.type()));
    }

    public static Expression ifExpression(Expression condition, Expression trueCase, Expression falseCase)
    {
        return new Case(ImmutableList.of(new WhenClause(condition, trueCase)), falseCase);
    }

    /// Build a [MatchClause] that matches when the [Match] operand equals `value`.
    /// The clause's lambda is `(parameter) -> parameter = value`, where `parameter` is
    /// the operand-bound lambda parameter. The caller supplies `parameter` — it must be
    /// allocated through [io.trino.sql.planner.SymbolAllocator] so it cannot collide with a
    /// symbol referenced in `value` or one allocated later.
    public static MatchClause equalityClause(Metadata metadata, CharVarcharCoercion charVarcharCoercion, Symbol parameter, Expression value, Expression result)
    {
        return new MatchClause(
                new Lambda(
                        ImmutableList.of(parameter),
                        comparison(metadata, charVarcharCoercion, EQUAL, new Reference(parameter.type(), parameter.name()), value)),
                result);
    }

    public static Constant row(List<Constant> fields)
    {
        RowType type = RowType.anonymous(fields.stream()
                .map(Constant::type)
                .toList());

        return new Constant(
                type,
                buildRowValue(type, builders -> {
                    for (int i = 0; i < fields.size(); ++i) {
                        writeNativeValue(fields.get(i).type(), builders.get(i), fields.get(i).value());
                    }
                }));
    }

    public static boolean isConstantNull(Expression expression)
    {
        return expression instanceof Constant constant && constant.value() == null;
    }

    public static boolean mayBeNull(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return mayBeNull(plannerContext, charVarcharCoercion, expression, true);
    }

    /**
     * Whether a comparison of non-null values of the type can be null, as for ROW(1, NULL) = ROW(1, 2).
     */
    public static boolean canNonNullValuesCompareNull(Type type)
    {
        return isStructural(type);
    }

    /**
     * Whether the function is a comparison that returns null only when one of its arguments is null. The comparison
     * operators are declared nullable for every type, although only some types need it.
     */
    public static boolean isComparisonNullOnlyForNullOperands(ResolvedFunction function)
    {
        return switch (operatorType(function).orElse(null)) {
            case EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> !canNonNullValuesCompareNull(function.signature().getArgumentType(0));
            case null, default -> false;
        };
    }

    /**
     * Returns true if the expression may return null when all symbol inputs are non-null.
     */
    public static boolean mayReturnNullOnNonNullInput(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return mayBeNull(plannerContext, charVarcharCoercion, expression, false);
    }

    private static boolean mayBeNull(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression, boolean referencesMayBeNull)
    {
        return switch (expression) {
            // These expressions never return null
            case Array _, Bind _, IsNull _, Lambda _, Row _ -> false;

            // These expressions may return null based on their operands
            case Call e -> switch (matchComparison(e)) {
                case null -> mayBeNull(plannerContext, charVarcharCoercion, e.function(), e.arguments(), referencesMayBeNull);
                // IDENTICAL is null-safe; other comparisons return null when one of their operands is null, and for some types for non-null operands too.
                case Comparison.Identical _ -> false;
                case Comparison comparison -> canNonNullValuesCompareNull(comparison.left().type()) ||
                        mayBeNull(plannerContext, charVarcharCoercion, comparison.left(), referencesMayBeNull) ||
                        mayBeNull(plannerContext, charVarcharCoercion, comparison.right(), referencesMayBeNull);
            };
            case Case e -> e.whenClauses().stream().anyMatch(clause -> mayBeNull(plannerContext, charVarcharCoercion, clause.result(), referencesMayBeNull)) ||
                    mayBeNull(plannerContext, charVarcharCoercion, e.defaultValue(), referencesMayBeNull);
            case Cast e -> mayBeNull(plannerContext, charVarcharCoercion, e, referencesMayBeNull);
            case Coalesce e -> e.operands().stream().allMatch(operand -> mayBeNull(plannerContext, charVarcharCoercion, operand, referencesMayBeNull));
            case In e -> canNonNullValuesCompareNull(e.value().type()) ||
                    mayBeNull(plannerContext, charVarcharCoercion, e.value(), referencesMayBeNull) ||
                    e.valueList().stream().anyMatch(value -> mayBeNull(plannerContext, charVarcharCoercion, value, referencesMayBeNull));
            case Let e -> mayBeNull(plannerContext, charVarcharCoercion, e.body(), referencesMayBeNull || mayBeNull(plannerContext, charVarcharCoercion, e.value(), referencesMayBeNull));
            case Logical e -> e.terms().stream().anyMatch(term -> mayBeNull(plannerContext, charVarcharCoercion, term, referencesMayBeNull));
            case Match e -> e.clauses().stream().anyMatch(clause -> mayBeNull(plannerContext, charVarcharCoercion, clause.result(), referencesMayBeNull)) ||
                    mayBeNull(plannerContext, charVarcharCoercion, e.defaultValue(), referencesMayBeNull);

            // These expressions may return null based on their own semantics
            case Constant e -> e.value() == null;
            case FieldReference _ -> true;
            case Reference _ -> referencesMayBeNull;
        };
    }

    private static boolean mayBeNull(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Cast cast, boolean referencesMayBeNull)
    {
        if (cast.expression().type().equals(cast.type())) {
            return mayBeNull(plannerContext, charVarcharCoercion, cast.expression(), referencesMayBeNull);
        }

        ResolvedFunction coercion = plannerContext.getMetadata().getCoercion(charVarcharCoercion, cast.expression().type(), cast.type());
        return mayBeNull(plannerContext, charVarcharCoercion, coercion, ImmutableList.of(cast.expression()), referencesMayBeNull);
    }

    private static boolean mayBeNull(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, ResolvedFunction function, List<Expression> arguments, boolean referencesMayBeNull)
    {
        if (function.functionNullability().isReturnNullable()) {
            return true;
        }

        for (int i = 0; i < arguments.size(); i++) {
            if (!function.functionNullability().isArgumentNullable(i) && mayBeNull(plannerContext, charVarcharCoercion, arguments.get(i), referencesMayBeNull)) {
                return true;
            }
        }

        return false;
    }

    public static boolean mayFail(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return switch (expression) {
            // These expressions never fail
            case Constant _, Lambda _, Reference _ -> false;
            case FieldReference e -> mayFail(plannerContext, charVarcharCoercion, e.base());

            // These expressions need to verify their operands
            case Array e -> e.elements().stream().anyMatch(element -> mayFail(plannerContext, charVarcharCoercion, element));
            case Bind e -> e.values().stream().anyMatch(value -> mayFail(plannerContext, charVarcharCoercion, value));
            case Call e -> switch (matchComparison(e)) {
                case null -> mayFail(e) || e.arguments().stream().anyMatch(argument -> mayFail(plannerContext, charVarcharCoercion, argument));
                case Comparison comparison -> mayFail(plannerContext, charVarcharCoercion, comparison.left()) || mayFail(plannerContext, charVarcharCoercion, comparison.right());
            };
            case Case e -> e.whenClauses().stream().anyMatch(clause -> mayFail(plannerContext, charVarcharCoercion, clause.operand()) || mayFail(plannerContext, charVarcharCoercion, clause.result())) ||
                    mayFail(plannerContext, charVarcharCoercion, e.defaultValue());
            case Cast e -> mayFail(plannerContext, charVarcharCoercion, e);
            case Coalesce e -> e.operands().stream().anyMatch(argument -> mayFail(plannerContext, charVarcharCoercion, argument));
            case In e -> mayFail(plannerContext, charVarcharCoercion, e.value()) || e.valueList().stream().anyMatch(argument -> mayFail(plannerContext, charVarcharCoercion, argument));
            case IsNull e -> mayFail(plannerContext, charVarcharCoercion, e.value());
            case Let e -> mayFail(plannerContext, charVarcharCoercion, e.value()) || mayFail(plannerContext, charVarcharCoercion, e.body());
            case Logical e -> e.terms().stream().anyMatch(argument -> mayFail(plannerContext, charVarcharCoercion, argument));
            case Row e -> e.items().stream().anyMatch(argument -> mayFail(plannerContext, charVarcharCoercion, argument));
            case Match e -> mayFail(plannerContext, charVarcharCoercion, e.operand()) ||
                    e.clauses().stream().anyMatch(clause -> mayFail(plannerContext, charVarcharCoercion, clause.predicate()) || mayFail(plannerContext, charVarcharCoercion, clause.lambda().body()) || mayFail(plannerContext, charVarcharCoercion, clause.result())) ||
                    mayFail(plannerContext, charVarcharCoercion, e.defaultValue());
        };
    }

    // TODO: record "safety" (can the cast fail at runtime) in Cast node
    private static boolean mayFail(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Cast cast)
    {
        if (mayFail(plannerContext, charVarcharCoercion, cast.expression())) {
            return true;
        }
        ResolvedFunction castFunction = plannerContext.getMetadata().getCoercion(charVarcharCoercion, cast.expression().type(), cast.type());
        if (castFunction.neverFails()) {
            return false;
        }

        TypeCoercion coercions = new TypeCoercion(plannerContext.getTypeManager()::getType, charVarcharCoercion);
        if (coercions.canCoerce(cast.expression().type(), cast.type())) {
            // Some coercions can fail, for example DATE to TIMESTAMP. This is deliberately not reported, because
            // it would block optimizations such as inferring an equijoin from a comparison of different types.
            return false;
        }

        if (cast.expression().type().equals(JSON) || cast.expression().type().equals(VARIANT)) {
            // Only scalar values can be cast to varchar, not arrays or objects
            return true;
        }

        return !cast.type().equals(VARCHAR);
    }

    private static boolean mayFail(Call call)
    {
        ResolvedFunction function = call.function();
        if (function.neverFails() || isDynamicFilterFunction(function.name())) {
            return false;
        }
        List<Expression> arguments = call.arguments();
        if (isModuloOrDivide(function) && arguments.get(1) instanceof Constant divisor && !canCauseDivisionByZeroError(divisor) && !canOverflowDivision(function, divisor)) {
            return false;
        }
        if (isRoundNumberToNonNegativeScale(function, arguments)) {
            return false;
        }
        if (isReplace(function) && !canReplaceGrowValue(arguments.get(1), arguments.get(2))) {
            return false;
        }
        return true;
    }

    // Rounding a NUMBER can be out of range only when it rounds to the left of the decimal point.
    private static boolean isRoundNumberToNonNegativeScale(ResolvedFunction function, List<Expression> arguments)
    {
        return function.name().equals(builtinFunctionName("round")) &&
                function.signature().getArgumentTypes().equals(ImmutableList.of(NUMBER, INTEGER)) &&
                arguments.get(1) instanceof Constant decimals &&
                (decimals.value() == null || (long) decimals.value() >= 0);
    }

    private static boolean isReplace(ResolvedFunction function)
    {
        // Plugins can add overloads for other argument types
        return function.name().equals(builtinFunctionName("replace")) &&
                function.signature().getArity() == 3 &&
                function.signature().getArgumentTypes().stream().allMatch(VarcharType.class::isInstance);
    }

    /// `replace` fails only when its result is too large, so it cannot fail when the result is never larger than the value.
    private static boolean canReplaceGrowValue(Expression search, Expression replacement)
    {
        if (!(replacement instanceof Constant replacementConstant)) {
            return true;
        }
        if (replacementConstant.value() == null) {
            return false; // the result is null
        }
        int replacementLength = ((Slice) replacementConstant.value()).length();
        if (replacementLength == 0) {
            return false;
        }
        if (!(search instanceof Constant searchConstant)) {
            return true;
        }
        if (searchConstant.value() == null) {
            return false; // the result is null
        }
        // An empty search string matches around every character, so any non-empty replacement grows the value
        return replacementLength > ((Slice) searchConstant.value()).length();
    }

    private static boolean isModuloOrDivide(ResolvedFunction function)
    {
        return (isModulo(function) || function.name().equals(builtinFunctionName(DIVIDE))) &&
                function.signature().getArity() == 2 &&
                isSameNumericKind(function.signature().getArgumentType(0), function.signature().getArgumentType(1));
    }

    /// Plugins can add overloads for other argument types, and nothing is known about how these fail.
    private static boolean isSameNumericKind(Type dividend, Type divisor)
    {
        return dividend.equals(divisor) || (dividend instanceof DecimalType && divisor instanceof DecimalType);
    }

    private static boolean isModulo(ResolvedFunction function)
    {
        return function.name().equals(builtinFunctionName(MODULO)) || function.name().equals(builtinFunctionName("mod"));
    }

    private static boolean canOverflowDivision(ResolvedFunction function, Constant divisor)
    {
        Object value = divisor.value();
        if (value == null) {
            return false;
        }
        boolean modulo = isModulo(function);
        return switch (divisor.type()) {
            case TinyintType _, SmallintType _, IntegerType _, BigintType _ -> !modulo && (long) value == -1; // the minimum value has no positive counterpart
            case DecimalType divisorType -> {
                if (modulo) {
                    yield false;
                }
                DecimalType dividendType = (DecimalType) function.signature().getArgumentType(0);
                BigInteger unscaledDivisor = divisorType.isShort() ? BigInteger.valueOf((long) value) : ((Int128) value).toBigInteger();
                BigDecimal maxDividend = new BigDecimal(BigInteger.TEN.pow(dividendType.getPrecision()).subtract(BigInteger.ONE), dividendType.getScale());
                BigDecimal positiveDivisor = new BigDecimal(unscaledDivisor.abs(), divisorType.getScale());
                // The result precision is capped, so the quotient of a small divisor may have too many digits. The operator
                // also fails for every dividend when it has to scale the dividend up by the maximum precision or more.
                DecimalType resultType = (DecimalType) function.signature().getReturnType();
                BigDecimal maxQuotient = maxDividend.divide(positiveDivisor, resultType.getScale(), HALF_UP);
                yield maxQuotient.precision() > resultType.getPrecision() ||
                        resultType.getScale() - dividendType.getScale() + divisorType.getScale() >= MAX_PRECISION;
            }
            case NumberType _ -> switch (((TrinoNumber) value).toBigDecimal()) {
                // The remainder is smaller than the divisor, so it always fits when the divisor is below 10^-currentMinScale()
                case TrinoNumber.BigDecimalValue(BigDecimal number) -> !modulo || number.precision() - number.scale() > -NumberType.currentMinScale();
                case TrinoNumber.Infinity _, TrinoNumber.NotANumber _ -> false;
            };
            default -> false;
        };
    }

    private static boolean canCauseDivisionByZeroError(Constant divisor)
    {
        Object value = divisor.value();
        if (value == null) {
            return false; // dividing by null is null
        }
        return switch (divisor.type()) {
            case TinyintType _, SmallintType _, IntegerType _, BigintType _ -> (long) value == 0;
            case DecimalType decimalType -> {
                if (decimalType.isShort()) {
                    yield (long) value == 0;
                }
                yield ((Int128) value).isZero();
            }
            case NumberType _ -> switch (((TrinoNumber) value).toBigDecimal()) {
                case TrinoNumber.BigDecimalValue(BigDecimal bigdecimal) -> bigdecimal.signum() == 0;
                case TrinoNumber.Infinity _, TrinoNumber.NotANumber _ -> false;
            };
            default -> true;
        };
    }

    public static Expression not(Metadata metadata, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return call(
                metadata.resolveBuiltinFunction(charVarcharCoercion, NOT_FUNCTION_NAME, ImmutableList.of(BOOLEAN)),
                expression);
    }
}
