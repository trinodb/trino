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
package io.trino.sql.planner.iterative.rule;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.metadata.OperatorNotFoundException;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.InterpretedFunctionInvoker;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Between;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.type.CoercionFailures;
import io.trino.type.TypeCoercion;

import java.lang.invoke.MethodHandle;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isFunctionPreimagesEnabled;
import static io.trino.operator.scalar.preimage.TimestampWithTimeZoneCastPreimage.isTimestampToTimestampWithTimeZoneInjectiveAt;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.between;
import static io.trino.sql.ir.IrExpressions.bindIfNecessary;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchBetween;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Given s of type S, a constant expression t of type T, and when an implicit
 * cast exists between S->T, converts expression of the form:
 *
 * <pre>
 * CAST(s as T) = t
 * </pre>
 * <p>
 * into
 *
 * <pre>
 * s = CAST(t as S)
 * </pre>
 * <p>
 * For example:
 *
 * <pre>
 * CAST(x AS bigint) = bigint '1'
 * </pre>
 * <p>
 * turns into
 *
 * <pre>
 * x = smallint '1'
 * </pre>
 * <p>
 * It can simplify expressions that are known to be true or false, and
 * remove the comparisons altogether. For example, give x::smallint,
 * for an expression like:
 *
 * <pre>
 * CAST(x AS bigint) > bigint '10000000'
 * </pre>
 * <p>
 * The same unwrapping applies to a BETWEEN range, rewriting
 *
 * <pre>
 * CAST(s AS T) BETWEEN t1 AND t2
 * </pre>
 * <p>
 * into an inclusive range on s. For example, given ts::timestamp(6),
 *
 * <pre>
 * CAST(ts AS date) BETWEEN date '2020-01-01' AND date '2020-01-02'
 * </pre>
 * <p>
 * turns into
 *
 * <pre>
 * ts BETWEEN timestamp '2020-01-01 00:00:00.000000' AND timestamp '2020-01-02 23:59:59.999999'
 * </pre>
 */
public class UnwrapCastInComparison
        extends ExpressionRewriteRuleSet
{
    // Safety measure to avoid producing large expression. The limit is arbitrary.
    private static final int MAX_EXPANDED_IN_LIST_SIZE = 10;

    public UnwrapCastInComparison(PlannerContext plannerContext)
    {
        super(createRewrite(plannerContext), session -> !isFunctionPreimagesEnabled(session));
    }

    private static ExpressionRewriter createRewrite(PlannerContext plannerContext)
    {
        requireNonNull(plannerContext, "plannerContext is null");

        return (expression, context) -> unwrapCasts(context.getSession(), plannerContext, context.getSymbolAllocator(), expression);
    }

    public static Expression unwrapCasts(
            Session session,
            PlannerContext plannerContext,
            SymbolAllocator symbolAllocator,
            Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new Visitor(plannerContext, session, symbolAllocator), expression);
    }

    private static class Visitor
            extends io.trino.sql.ir.ExpressionRewriter<Void>
    {
        private final PlannerContext plannerContext;
        private final Session session;
        private final SymbolAllocator symbolAllocator;
        private final InterpretedFunctionInvoker functionInvoker;
        private final IrExpressionOptimizer optimizer;

        public Visitor(PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
        {
            this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
            this.session = requireNonNull(session, "session is null");
            this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
            this.functionInvoker = new InterpretedFunctionInvoker(plannerContext.getFunctionManager());
            this.optimizer = plannerContext.getExpressionOptimizer();
        }

        @Override
        public Expression rewriteCall(Call node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            Call expression = treeRewriter.defaultRewrite(node, null);
            if (!(matchComparison(expression) instanceof Comparison comparison)) {
                return expression;
            }
            // The unwrap logic expects the cast on the left. Try the flipped form when the cast is on the right,
            // but preserve the original comparison when it cannot be unwrapped.
            if (comparison.right() instanceof Cast cast) {
                return tryUnwrapCast(comparison.operator().flip(), comparison.right(), comparison.left())
                        .filter(unwrapped -> keepsSourceFailures(unwrapped, cast.expression()))
                        .orElse(expression);
            }
            if (comparison.left() instanceof Cast cast) {
                return tryUnwrapCast(comparison.operator(), comparison.left(), comparison.right())
                        .filter(unwrapped -> keepsSourceFailures(unwrapped, cast.expression()))
                        .orElse(expression);
            }
            return expression;
        }

        /// Whether `unwrapped` still evaluates `source` wherever `source` may fail. A rewrite can reduce the
        /// comparison to a constant, or to a test of whether `source` is null, when no value of `source` can satisfy
        /// it. That is valid only if `source` cannot fail: a failure of `source` decides the comparison, so it must
        /// be raised.
        private boolean keepsSourceFailures(Expression unwrapped, Expression source)
        {
            if (!mayFail(plannerContext, getCharVarcharCoercion(session), source)) {
                return true;
            }
            return !(unwrapped instanceof Constant)
                    && !unwrapped.equals(falseIfNotNull(source))
                    && !unwrapped.equals(trueIfNotNull(source));
        }

        @Override
        public Expression rewriteLet(Let node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            Let expression = treeRewriter.defaultRewrite(node, null);
            // A BETWEEN over a non-trivial value binds it in a Let; unwrap a cast in that bound value here.
            return unwrapCastInBetween(expression).orElse(expression);
        }

        @Override
        public Expression rewriteIn(In node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            In expression = treeRewriter.defaultRewrite(node, null);
            return unwrapCastInIn(expression).orElse(expression);
        }

        /// Unwraps the cast in `CAST(s AS T) IN (t1, ..., tn)`. Returns `s IN (t1', ..., tn')` if possible,
        /// otherwise, if `s` is simple and deterministic and `n` is small, returns disjuncts over `s`.
        private Optional<Expression> unwrapCastInIn(In node)
        {
            if (!(node.value() instanceof Cast cast)) {
                return Optional.empty();
            }
            List<Expression> items = node.valueList();
            if (items.isEmpty()) {
                // v in () handled elsewhere
                return Optional.empty();
            }
            Expression source = cast.expression();

            List<Expression> disjuncts = new ArrayList<>();
            List<Expression> equalityValues = new ArrayList<>();
            boolean rebuildsIn = true;
            for (int i = 0; i < items.size(); i++) {
                Optional<Expression> unwrapped = tryUnwrapCast(EQUAL, cast, items.get(i));
                if (unwrapped.isEmpty()) {
                    return Optional.empty();
                }
                if (isNeverSatisfied(unwrapped.get(), source)) {
                    // Drop: no source value matches, and a null source is null with or without this item.
                    continue;
                }
                disjuncts.add(unwrapped.get());
                if (rebuildsIn) {
                    Optional<Expression> value = equalityValue(unwrapped.get(), source);
                    if (value.isPresent()) {
                        equalityValues.add(value.get());
                    }
                    else {
                        rebuildsIn = false;
                        // This item unwrapped to a non-equality, so we won't rebuild an IN list.
                        // We can produce disjuncts only when source is cheap, deterministic, and
                        // the resulting disjunct won't be very large (inefficient).
                        boolean canRepeatSource = isCastOverTrivial(cast);
                        int expectedFinalDisjuncts = disjuncts.size() + (items.size() - i - 1);
                        if (!canRepeatSource || expectedFinalDisjuncts > MAX_EXPANDED_IN_LIST_SIZE) {
                            return Optional.empty();
                        }
                    }
                }
            }
            verify(!rebuildsIn || disjuncts.size() == equalityValues.size(), "Every kept item should have an equality value");
            if (disjuncts.isEmpty()) {
                return Optional.of(falseIfNotNull(source)).filter(unwrapped -> keepsSourceFailures(unwrapped, source));
            }
            if (rebuildsIn && equalityValues.size() > 1) {
                // Every item unwrapped to an equality, so keep the IN.
                return Optional.of(new In(source, equalityValues));
            }
            return Optional.of(or(disjuncts));
        }

        /// The value an unwrapped item compares `source` to, when the item is an equality; empty when it
        /// unwrapped to something else, such as the range a `CAST(ts AS date)` item unwraps to.
        private static Optional<Expression> equalityValue(Expression unwrapped, Expression source)
        {
            if (unwrapped.equals(new Constant(BOOLEAN, null))) {
                // A null item compares to null whatever the source is, which is what a null in an IN list means.
                return Optional.of(new Constant(source.type(), null));
            }
            return comparisonBound(unwrapped, source)
                    .filter(bound -> bound.operator() == EQUAL)
                    .map(bound -> new Constant(source.type(), bound.value()));
        }

        private Optional<Expression> unwrapCastInBetween(Expression expression)
        {
            if (!(matchBetween(expression) instanceof Between range) || !(range.value() instanceof Cast cast)) {
                return Optional.empty();
            }

            Expression source = cast.expression();
            Type sourceType = source.type();
            // Unwrap each half of the BETWEEN independently, as the lower and upper comparison against the cast.
            Expression low = tryUnwrapCast(GREATER_THAN_OR_EQUAL, cast, range.min())
                    .orElseGet(() -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, cast, range.min()));
            Expression high = tryUnwrapCast(LESS_THAN_OR_EQUAL, cast, range.max())
                    .orElseGet(() -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN_OR_EQUAL, cast, range.max()));

            // Unwrapping can collapse a bound to a constant truth value when the literal falls outside the source
            // type range: a never-satisfied bound empties the range, an always-satisfied bound drops out.
            if (isNeverSatisfied(low, source) || isNeverSatisfied(high, source)) {
                return Optional.of(falseIfNotNull(source)).filter(unwrapped -> keepsSourceFailures(unwrapped, source));
            }
            boolean lowAlwaysHolds = trueIfNotNull(source).equals(low);
            boolean highAlwaysHolds = trueIfNotNull(source).equals(high);
            if (lowAlwaysHolds && highAlwaysHolds) {
                return Optional.of(trueIfNotNull(source)).filter(unwrapped -> keepsSourceFailures(unwrapped, source));
            }
            if (lowAlwaysHolds) {
                return Optional.of(high);
            }
            if (highAlwaysHolds) {
                return Optional.of(low);
            }

            // Each surviving bound must be a comparison of the source against a constant; otherwise leave the
            // BETWEEN untouched.
            Optional<ComparisonBound> lowBound = comparisonBound(low, source);
            Optional<ComparisonBound> highBound = comparisonBound(high, source);
            if (lowBound.isEmpty() || highBound.isEmpty()) {
                return Optional.empty();
            }
            ComparisonBound normalizedLow = lowBound.orElseThrow();
            ComparisonBound normalizedHigh = highBound.orElseThrow();

            // Rebuild an inclusive BETWEEN when the two comparisons form a lower/upper pair whose strict ends have
            // an inclusive neighbor; otherwise keep them as a conjunction.
            Optional<Object> inclusiveLow = inclusiveLowBound(sourceType, normalizedLow);
            Optional<Object> inclusiveHigh = inclusiveHighBound(sourceType, normalizedHigh);
            if (inclusiveLow.isEmpty() || inclusiveHigh.isEmpty()) {
                // The conjunction references the cast source in both halves; bind a non-trivial source once so it is
                // evaluated a single time, and rebuild each comparison against the bound operand.
                return Optional.of(bindSourceIfNecessary(source, operand -> and(
                        comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), normalizedLow.operator(), operand, new Constant(sourceType, normalizedLow.value())),
                        comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), normalizedHigh.operator(), operand, new Constant(sourceType, normalizedHigh.value())))));
            }
            if (compare(sourceType, inclusiveLow.get(), inclusiveHigh.get()) > 0) {
                return Optional.of(falseIfNotNull(source));
            }
            return Optional.of(between(plannerContext.getMetadata(), getCharVarcharCoercion(session), symbolAllocator, source, new Constant(sourceType, inclusiveLow.get()), new Constant(sourceType, inclusiveHigh.get())));
        }

        private static boolean isNeverSatisfied(Expression bound, Expression source)
        {
            return FALSE.equals(bound) || falseIfNotNull(source).equals(bound);
        }

        // A comparison of the source against a non-null constant, with the source normalized to the left operand.
        private record ComparisonBound(ComparisonOperator operator, Object value) {}

        private static Optional<ComparisonBound> comparisonBound(Expression bound, Expression source)
        {
            if (!(matchComparison(bound) instanceof Comparison comparison)) {
                return Optional.empty();
            }
            ComparisonOperator operator;
            Expression other;
            if (source.equals(comparison.left())) {
                operator = comparison.operator();
                other = comparison.right();
            }
            else if (source.equals(comparison.right())) {
                // comparison() canonicalizes operand order, so an unwrapped `source >= x` surfaces as `x <= source`.
                operator = comparison.operator().flip();
                other = comparison.left();
            }
            else {
                return Optional.empty();
            }
            if (other instanceof Constant(Type _, Object value) && value != null) {
                return Optional.of(new ComparisonBound(operator, value));
            }
            return Optional.empty();
        }

        // The inclusive lower bound value, tightening a strict `>` to its next value; empty when the operator is not
        // a lower bound or the next value does not exist.
        private static Optional<Object> inclusiveLowBound(Type sourceType, ComparisonBound bound)
        {
            return switch (bound.operator()) {
                case GREATER_THAN_OR_EQUAL -> Optional.of(bound.value());
                case GREATER_THAN -> sourceType.getNextValue(bound.value());
                default -> Optional.empty();
            };
        }

        // The inclusive upper bound value, tightening a strict `<` to its previous value; empty when the operator is
        // not an upper bound or the previous value does not exist.
        private static Optional<Object> inclusiveHighBound(Type sourceType, ComparisonBound bound)
        {
            return switch (bound.operator()) {
                case LESS_THAN_OR_EQUAL -> Optional.of(bound.value());
                case LESS_THAN -> sourceType.getPreviousValue(bound.value());
                default -> Optional.empty();
            };
        }

        private Optional<Expression> tryUnwrapCast(ComparisonOperator operator, Expression originalLeft, Expression originalRight)
        {
            // Canonicalization is handled by CanonicalizeExpressionRewriter
            if (!(originalLeft instanceof Cast cast)) {
                return Optional.empty();
            }

            Expression right = optimizer.process(originalRight, session, symbolAllocator, ImmutableMap.of()).orElse(originalRight);

            if (right instanceof Constant constant && constant.value() == null) {
                return Optional.of(switch (operator) {
                    case EQUAL, NOT_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL -> new Constant(BOOLEAN, null);
                    case IDENTICAL -> new IsNull(cast);
                });
            }

            if (!(right instanceof Constant(Type _, Object rightValue))) {
                return Optional.empty();
            }

            Type sourceType = cast.expression().type();
            Type targetType = originalRight.type();

            // A cast from a timestamp to a date succeeds on every timestamp, so it is not a coercion that may fail
            if (sourceType instanceof TimestampType timestampType && targetType == DATE) {
                return unwrapTimestampToDateCast(timestampType, operator, cast.expression(), (long) rightValue);
            }

            // A coercion that fails on some input decides the comparison there, so it cannot be removed
            if (CoercionFailures.mayFail(sourceType, targetType)) {
                return Optional.empty();
            }

            if (targetType instanceof TimestampWithTimeZoneType timestampWithTimeZoneType) {
                // Note: two TIMESTAMP WITH TIME ZONE values differing in zone only (same instant) are considered equal.
                rightValue = withTimeZone(timestampWithTimeZoneType, rightValue, session.getTimeZoneKey());
            }

            if (sourceType instanceof CharType charType && targetType instanceof VarcharType varcharType) {
                return unwrapCharToVarcharCast(charType, varcharType, operator, cast.expression(), (Slice) rightValue);
            }

            if (sourceType instanceof VarcharType varcharType && targetType instanceof CharType charType) {
                return unwrapVarcharToCharCast(varcharType, charType, operator, cast.expression(), (Slice) rightValue);
            }

            if (!isInjectiveOrderPreservingCastAtValue(sourceType, targetType, rightValue)) {
                return Optional.empty();
            }

            // Handle comparison against NaN.
            // It must be done before source type range bounds are compared to target value.
            if (isFloatingPointNaN(targetType, rightValue)) {
                switch (operator) {
                    case EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> {
                        return Optional.of(falseIfNotNull(cast.expression()));
                    }
                    case NOT_EQUAL -> {
                        return Optional.of(trueIfNotNull(cast.expression()));
                    }
                    case IDENTICAL -> {
                        if (!typeHasNaN(sourceType)) {
                            return Optional.of(FALSE);
                        }
                        // NaN on the right of comparison will be cast to source type later
                    }
                    default -> throw new UnsupportedOperationException("Not yet implemented: " + operator);
                }
            }

            ResolvedFunction sourceToTarget = plannerContext.getMetadata().getCoercion(getCharVarcharCoercion(session), sourceType, targetType);

            Optional<Type.Range> sourceRange = sourceType.getRange();
            if (sourceRange.isPresent()) {
                Object max = sourceRange.get().getMax();
                Object maxInTargetType = null;
                try {
                    maxInTargetType = coerce(max, sourceToTarget);
                }
                catch (RuntimeException e) {
                    // Coercion may fail e.g. for out of range values, it's not guaranteed to be "saturated"
                }
                if (maxInTargetType != null) {
                    // NaN values of `right` are excluded at this point. Otherwise, NaN would be recognized as
                    // greater than source type upper bound, and incorrect expression might be derived.
                    int upperBoundComparison = compare(targetType, rightValue, maxInTargetType);
                    if (upperBoundComparison > 0) {
                        // larger than maximum representable value
                        return Optional.of(switch (operator) {
                            case EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL -> falseIfNotNull(cast.expression());
                            case NOT_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> trueIfNotNull(cast.expression());
                            case IDENTICAL -> FALSE;
                        });
                    }

                    if (upperBoundComparison == 0) {
                        // equal to max representable value
                        return Optional.of(switch (operator) {
                            case GREATER_THAN -> falseIfNotNull(cast.expression());
                            case GREATER_THAN_OR_EQUAL -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), EQUAL, cast.expression(), new Constant(sourceType, max));
                            case LESS_THAN_OR_EQUAL -> trueIfNotNull(cast.expression());
                            case LESS_THAN -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), NOT_EQUAL, cast.expression(), new Constant(sourceType, max));
                            case EQUAL, NOT_EQUAL, IDENTICAL -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), operator, cast.expression(), new Constant(sourceType, max));
                        });
                    }

                    Object min = sourceRange.get().getMin();
                    Object minInTargetType = coerce(min, sourceToTarget);

                    int lowerBoundComparison = compare(targetType, rightValue, minInTargetType);
                    if (lowerBoundComparison < 0) {
                        // smaller than minimum representable value
                        return Optional.of(switch (operator) {
                            case NOT_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL -> trueIfNotNull(cast.expression());
                            case EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> falseIfNotNull(cast.expression());
                            case IDENTICAL -> FALSE;
                        });
                    }

                    if (lowerBoundComparison == 0) {
                        // equal to min representable value
                        return Optional.of(switch (operator) {
                            case LESS_THAN -> falseIfNotNull(cast.expression());
                            case LESS_THAN_OR_EQUAL -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), EQUAL, cast.expression(), new Constant(sourceType, min));
                            case GREATER_THAN_OR_EQUAL -> trueIfNotNull(cast.expression());
                            case GREATER_THAN -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), NOT_EQUAL, cast.expression(), new Constant(sourceType, min));
                            case EQUAL, NOT_EQUAL, IDENTICAL -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), operator, cast.expression(), new Constant(sourceType, min));
                        });
                    }
                }
            }

            ResolvedFunction targetToSource;
            try {
                targetToSource = plannerContext.getMetadata().getCoercion(getCharVarcharCoercion(session), targetType, sourceType);
            }
            catch (OperatorNotFoundException e) {
                // Without a cast between target -> source, there's nothing more we can do
                return Optional.empty();
            }

            Object literalInSourceType;
            try {
                literalInSourceType = coerce(rightValue, targetToSource);
            }
            catch (TrinoException e) {
                // A failure to cast from target -> source type could be because:
                //  1. missing cast
                //  2. bad implementation
                //  3. out of range or otherwise unrepresentable value
                // Since we can't distinguish between those cases, take the conservative option
                // and bail out.
                return Optional.empty();
            }

            if (targetType.isOrderable()) {
                Object roundtripLiteral = coerce(literalInSourceType, sourceToTarget);

                int literalVsRoundtripped = compare(targetType, rightValue, roundtripLiteral);

                if (literalVsRoundtripped > 0) {
                    // cast rounded down
                    return Optional.of(switch (operator) {
                        case EQUAL -> falseIfNotNull(cast.expression());
                        case NOT_EQUAL -> trueIfNotNull(cast.expression());
                        case IDENTICAL -> FALSE;
                        case LESS_THAN, LESS_THAN_OR_EQUAL -> {
                            if (sourceRange.isPresent() && compare(sourceType, sourceRange.get().getMin(), literalInSourceType) == 0) {
                                yield comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), EQUAL, cast.expression(), new Constant(sourceType, literalInSourceType));
                            }
                            yield comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN_OR_EQUAL, cast.expression(), new Constant(sourceType, literalInSourceType));
                        }
                        // We expect implicit coercions to be order-preserving, so the result of converting back from target -> source cannot produce a value
                        // larger than the next value in the source type
                        case GREATER_THAN, GREATER_THAN_OR_EQUAL -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN, cast.expression(), new Constant(sourceType, literalInSourceType));
                    });
                }

                if (literalVsRoundtripped < 0) {
                    // cast rounded up
                    return Optional.of(switch (operator) {
                        case EQUAL -> falseIfNotNull(cast.expression());
                        case NOT_EQUAL -> trueIfNotNull(cast.expression());
                        case IDENTICAL -> FALSE;
                        // We expect implicit coercions to be order-preserving, so the result of converting back from target -> source cannot produce a value
                        // smaller than the next value in the source type
                        case LESS_THAN, LESS_THAN_OR_EQUAL -> comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN, cast.expression(), new Constant(sourceType, literalInSourceType));
                        case GREATER_THAN, GREATER_THAN_OR_EQUAL -> sourceRange.isPresent() && compare(sourceType, sourceRange.get().getMax(), literalInSourceType) == 0 ?
                                comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), EQUAL, cast.expression(), new Constant(sourceType, literalInSourceType)) :
                                comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, cast.expression(), new Constant(sourceType, literalInSourceType));
                    });
                }
            }

            return Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), operator, cast.expression(), new Constant(sourceType, literalInSourceType)));
        }

        private Optional<Expression> unwrapCharToVarcharCast(CharType charType, VarcharType varcharType, ComparisonOperator operator, Expression charExpression, Slice value)
        {
            // CHAR -> VARCHAR trims trailing spaces, and CHAR comparison is PAD SPACE while VARCHAR comparison is
            // NO PAD, so an ordering comparison does not translate to a CHAR comparison. Only the equality family is
            // safe to unwrap; leave ordering comparisons as a residual filter.
            if (operator != EQUAL && operator != NOT_EQUAL && operator != IDENTICAL) {
                return Optional.empty();
            }

            // CHAR -> VARCHAR(y) with y shorter than the char length is not injective on the source: distinct char
            // values that share their first y characters collapse to the same varchar, so a single char equality
            // cannot represent the comparison. The implicit coercion is always CHAR(n) -> VARCHAR(n) (y == n), so this
            // only guards explicit narrowing casts.
            if (!varcharType.isUnbounded() && varcharType.getBoundedLength() < charType.getLength()) {
                return Optional.empty();
            }

            ResolvedFunction varcharToChar;
            ResolvedFunction charToVarchar;
            try {
                varcharToChar = plannerContext.getMetadata().getCoercion(getCharVarcharCoercion(session), varcharType, charType);
                charToVarchar = plannerContext.getMetadata().getCoercion(getCharVarcharCoercion(session), charType, varcharType);
            }
            catch (OperatorNotFoundException e) {
                return Optional.empty();
            }

            Object literalInChar;
            try {
                literalInChar = coerce(value, varcharToChar);
            }
            catch (TrinoException e) {
                return Optional.empty();
            }

            // The literal round-trips through char(n) unchanged exactly when it has no trailing spaces and fits in
            // char(n). In that case CAST(c AS varchar) = v is equivalent to c = CAST(v AS char(n)); otherwise no char
            // value's (trimmed) varchar form can equal the literal, so the equality is unsatisfiable.
            if (value.equals(coerce(literalInChar, charToVarchar))) {
                return Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), operator, charExpression, new Constant(charType, literalInChar)));
            }
            return Optional.of(switch (operator) {
                case EQUAL -> falseIfNotNull(charExpression);
                case NOT_EQUAL -> trueIfNotNull(charExpression);
                case IDENTICAL -> FALSE;
                default -> throw new IllegalStateException("Unexpected operator: " + operator);
            });
        }

        private Optional<Expression> unwrapVarcharToCharCast(VarcharType varcharType, CharType charType, ComparisonOperator operator, Expression varcharExpression, Slice value)
        {
            // CHAR comparison is PAD SPACE while VARCHAR comparison is NO PAD, so the cast does not preserve order:
            // VARCHAR 'ab' sorts before 'ab\0', while CHAR 'ab' sorts after CHAR 'ab\0'. Only the equality family is
            // safe to unwrap; leave ordering comparisons as a residual filter.
            if (operator != EQUAL && operator != NOT_EQUAL && operator != IDENTICAL) {
                return Optional.empty();
            }

            // VARCHAR(x) -> CHAR(n) with x longer than the char length is not injective on the source: distinct
            // varchar values that share their first n characters collapse to the same char, so a single varchar
            // equality cannot represent the comparison.
            if (varcharType.isUnbounded() || varcharType.getBoundedLength() > charType.getLength()) {
                return Optional.empty();
            }

            // Char values are stored with trailing spaces trimmed, and the cast trims them too, so every varchar of
            // the form value + padding casts to value. The literal is the sole source value only when it leaves no
            // room for padding, that is when it is as long as the source varchar.
            int valueLength = countCodePoints(value);
            if (valueLength == varcharType.getBoundedLength()) {
                return Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), operator, varcharExpression, new Constant(varcharType, value)));
            }

            // A literal longer than the source varchar has no source value at all, since the cast never lengthens.
            if (valueLength > varcharType.getBoundedLength()) {
                return Optional.of(switch (operator) {
                    case EQUAL -> falseIfNotNull(varcharExpression);
                    case NOT_EQUAL -> trueIfNotNull(varcharExpression);
                    case IDENTICAL -> FALSE;
                    default -> throw new IllegalStateException("Unexpected operator: " + operator);
                });
            }

            // The literal is shorter than the source varchar, so it has several source values differing in padding.
            return Optional.empty();
        }

        private Optional<Expression> unwrapTimestampToDateCast(TimestampType sourceType, ComparisonOperator operator, Expression timestampExpression, long date)
        {
            ResolvedFunction targetToSource;
            try {
                targetToSource = plannerContext.getMetadata().getCoercion(getCharVarcharCoercion(session), DATE, sourceType);
            }
            catch (OperatorNotFoundException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, e);
            }

            // A date beyond the range of the timestamp has no bound in it, so the comparison is left unchanged
            Expression dateTimestamp;
            Expression nextDateTimestamp;
            try {
                dateTimestamp = new Constant(sourceType, coerce(date, targetToSource));
                nextDateTimestamp = new Constant(sourceType, coerce(date + 1, targetToSource));
            }
            catch (TrinoException e) {
                return Optional.empty();
            }

            return switch (operator) {
                case EQUAL -> Optional.of(bindSourceIfNecessary(timestampExpression, operand ->
                        and(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, operand, dateTimestamp),
                                comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN, operand, nextDateTimestamp))));
                case NOT_EQUAL -> Optional.of(bindSourceIfNecessary(timestampExpression, operand ->
                        or(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN, operand, dateTimestamp),
                                comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, operand, nextDateTimestamp))));
                case LESS_THAN -> Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN, timestampExpression, dateTimestamp));
                case LESS_THAN_OR_EQUAL -> Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN, timestampExpression, nextDateTimestamp));
                case GREATER_THAN -> Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, timestampExpression, nextDateTimestamp));
                case GREATER_THAN_OR_EQUAL -> Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, timestampExpression, dateTimestamp));
                case IDENTICAL -> Optional.of(bindSourceIfNecessary(timestampExpression, operand ->
                        and(not(plannerContext.getMetadata(), getCharVarcharCoercion(session), new IsNull(operand)),
                                comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, operand, dateTimestamp),
                                comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), LESS_THAN, operand, nextDateTimestamp))));
            };
        }

        private Expression bindSourceIfNecessary(Expression source, Function<Expression, Expression> body)
        {
            // A cast over a reference or constant is cheap and deterministic, and must stay inline so a later
            // unwrap pass can reach the underlying column and push the predicate into the scan; bind anything
            // else once so a non-trivial source is evaluated a single time.
            if (isCastOverTrivial(source)) {
                return body.apply(source);
            }
            return bindIfNecessary(symbolAllocator, "operand", source, body);
        }

        private static boolean isCastOverTrivial(Expression value)
        {
            return value instanceof Cast cast
                    && (cast.expression() instanceof Reference
                    || cast.expression() instanceof Constant
                    || isCastOverTrivial(cast.expression()));
        }

        /// Determines whether the cast from `source` to `target` is order-preserving and
        /// injective at `value` — i.e. at most one value of the source type casts to `value`.
        ///
        /// @param value a value of the target type
        private boolean isInjectiveOrderPreservingCastAtValue(Type source, Type target, Object value)
        {
            if ((source.equals(BIGINT) && target.equals(DOUBLE)) ||
                    (source.equals(BIGINT) && target.equals(REAL)) ||
                    (source.equals(INTEGER) && target.equals(REAL))) {
                // Not every BIGINT fits in DOUBLE/REAL due to 64 bit vs 53-bit/23-bit mantissa. Similarly,
                // not every INTEGER fits in a REAL (32-bit vs 23-bit mantissa)
                if (target.equals(DOUBLE)) {
                    double doubleValue = (double) value;
                    return doubleValue > Long.MAX_VALUE ||
                            doubleValue < Long.MIN_VALUE ||
                            Double.isNaN(doubleValue) ||
                            (doubleValue > -1L << 53 && doubleValue < 1L << 53); // in (-2^53, 2^53), bigint follows an injective implicit coercion w.r.t double
                }
                float realValue = intBitsToFloat(toIntExact((long) value));
                return (source.equals(BIGINT) && (realValue > Long.MAX_VALUE || realValue < Long.MIN_VALUE)) ||
                        (source.equals(INTEGER) && (realValue > Integer.MAX_VALUE || realValue < Integer.MIN_VALUE)) ||
                        Float.isNaN(realValue) ||
                        (realValue > -1L << 23 && realValue < 1L << 23); // in (-2^23, 2^23), bigint (and integer) follows an injective implicit coercion w.r.t real
            }

            if (source instanceof DecimalType decimalType) {
                int precision = decimalType.getPrecision();

                if (precision > 15 && target.equals(DOUBLE)) {
                    // decimal(p,s) with p > 15 doesn't fit in a double without loss
                    return false;
                }

                if (precision > 7 && target.equals(REAL)) {
                    // decimal(p,s) with p > 7 doesn't fit in a double without loss
                    return false;
                }
            }

            if (target instanceof TimestampWithTimeZoneType timestampWithTimeZoneType) {
                if (source instanceof DateType) {
                    // Cast from TIMESTAMP WITH TIME ZONE to DATE and back to TIMESTAMP WITH TIME ZONE does not round trip, unless the value's zone is equal to session zone
                    if (!getTimeZone(timestampWithTimeZoneType, value).equals(session.getTimeZoneKey())) {
                        return false;
                    }

                    // Cast from DATE to TIMESTAMP WITH TIME ZONE is not monotonic when there is a forward DST change in the session zone
                    return isTimestampToTimestampWithTimeZoneInjectiveAt(session.getTimeZoneKey().getZoneId(), getInstantWithTruncation(timestampWithTimeZoneType, value));
                }
                if (source instanceof TimestampType timestampType) {
                    // Cast from TIMESTAMP(p) to TIMESTAMP(q) WITH TIME ZONE with q < p rounds, so it is not injective
                    if (timestampType.getPrecision() > timestampWithTimeZoneType.getPrecision()) {
                        return false;
                    }

                    // Cast from TIMESTAMP WITH TIME ZONE to TIMESTAMP and back to TIMESTAMP WITH TIME ZONE does not round trip, unless the value's zone is equal to session zone
                    if (!getTimeZone(timestampWithTimeZoneType, value).equals(session.getTimeZoneKey())) {
                        return false;
                    }

                    // Cast from TIMESTAMP to TIMESTAMP WITH TIME ZONE is not monotonic when there is a forward DST change in the session zone
                    return isTimestampToTimestampWithTimeZoneInjectiveAt(session.getTimeZoneKey().getZoneId(), getInstantWithTruncation(timestampWithTimeZoneType, value));
                }
                // CAST from TIMESTAMP WITH TIME ZONE to d and back to TIMESTAMP WITH TIME ZONE does not round trip for most types d
                // TODO add test coverage
                return false;
            }

            if (target instanceof TimeWithTimeZoneType) {
                // For example, CAST from TIME WITH TIME ZONE to TIME and back to TIME WITH TIME ZONE does not round trip

                // TODO add test coverage
                return false;
            }

            // Well-behaved implicit casts are injective
            return new TypeCoercion(plannerContext.getTypeManager()::getType, getCharVarcharCoercion(session)).canCoerce(source, target);
        }

        private Object coerce(Object value, ResolvedFunction coercion)
        {
            return functionInvoker.invoke(coercion, session.toConnectorSession(), value);
        }

        private int compare(Type type, Object first, Object second)
        {
            requireNonNull(first, "first is null");
            requireNonNull(second, "second is null");
            // choice of placing unordered values first or last does not matter for this code
            MethodHandle comparisonOperator = plannerContext.getTypeOperators().getComparisonUnorderedLastOperator(type, InvocationConvention.simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL));
            try {
                return toIntExact((long) comparisonOperator.invoke(first, second));
            }
            catch (Throwable throwable) {
                Throwables.throwIfUnchecked(throwable);
                throw new TrinoException(GENERIC_INTERNAL_ERROR, throwable);
            }
        }

        public Expression trueIfNotNull(Expression argument)
        {
            return or(not(plannerContext.getMetadata(), getCharVarcharCoercion(session), new IsNull(argument)), new Constant(BOOLEAN, null));
        }
    }

    /**
     * Replace time zone component of a {@link TimestampWithTimeZoneType} value with a given one, preserving point in time
     * (equivalent to {@link java.time.ZonedDateTime#withZoneSameInstant}.
     */
    private static Object withTimeZone(TimestampWithTimeZoneType type, Object value, TimeZoneKey newZone)
    {
        if (type.isShort()) {
            return packDateTimeWithZone(unpackMillisUtc((long) value), newZone);
        }
        LongTimestampWithTimeZone longTimestampWithTimeZone = (LongTimestampWithTimeZone) value;
        return LongTimestampWithTimeZone.fromEpochMillisAndFraction(longTimestampWithTimeZone.getEpochMillis(), longTimestampWithTimeZone.getPicosOfMilli(), newZone);
    }

    private static TimeZoneKey getTimeZone(TimestampWithTimeZoneType type, Object value)
    {
        if (type.isShort()) {
            return unpackZoneKey(((long) value));
        }
        return TimeZoneKey.getTimeZoneKey(((LongTimestampWithTimeZone) value).getTimeZoneKey());
    }

    private static Instant getInstantWithTruncation(TimestampWithTimeZoneType type, Object value)
    {
        if (type.isShort()) {
            return Instant.ofEpochMilli(unpackMillisUtc(((long) value)));
        }
        LongTimestampWithTimeZone longTimestampWithTimeZone = (LongTimestampWithTimeZone) value;
        return Instant.ofEpochMilli(longTimestampWithTimeZone.getEpochMillis())
                .plus(longTimestampWithTimeZone.getPicosOfMilli() / PICOSECONDS_PER_NANOSECOND, ChronoUnit.NANOS);
    }

    public static Expression falseIfNotNull(Expression argument)
    {
        return and(new IsNull(argument), new Constant(BOOLEAN, null));
    }
}
