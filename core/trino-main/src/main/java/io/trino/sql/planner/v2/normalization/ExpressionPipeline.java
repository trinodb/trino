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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.metadata.FunctionPreimages;
import io.trino.operator.scalar.ArrayDistinctFunction;
import io.trino.operator.scalar.ArraySortFunction;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.ComparisonPreimages;
import io.trino.sql.planner.ConnectorExpressionTranslator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.rewrite.LambdaCaptureDesugaringRewriter;
import io.trino.sql.planner.rewrite.PredicateNormalization;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.UnknownType;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isFunctionPreimagesEnabled;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.TryCastFunction.TRY_CAST_FUNCTION_NAME;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.canNonNullValuesCompareNull;
import static io.trino.sql.ir.IrExpressions.cast;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.combinePredicates;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.extractDisjuncts;
import static io.trino.sql.ir.IrUtils.extractPredicates;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areValuesEqualToThemselves;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

/**
 * Simplifies the expressions of one query.
 * <p>
 * The steps of the normalizer move expressions around far more often than they change them, so the result for each
 * expression is remembered. The key is the expression object, because comparing large expressions costs more than
 * simplifying them.
 */
final class ExpressionPipeline
{
    private static final CatalogSchemaFunctionName NOT_NAME = builtinFunctionName(NOT_FUNCTION_NAME);
    private static final CatalogSchemaFunctionName DATE_NAME = builtinFunctionName("date");
    private static final CatalogSchemaFunctionName DATE_TRUNC_NAME = builtinFunctionName("date_trunc");
    private static final CatalogSchemaFunctionName TRY_CAST_NAME = builtinFunctionName(TRY_CAST_FUNCTION_NAME);
    private static final CatalogSchemaFunctionName ARRAY_DISTINCT_NAME = builtinFunctionName(ArrayDistinctFunction.NAME);
    private static final CatalogSchemaFunctionName ARRAY_SORT_NAME = builtinFunctionName(ArraySortFunction.NAME);
    private static final List<OperatorType> COMMUTATIVE_OPERATORS = ImmutableList.of(OperatorType.EQUAL, OperatorType.IDENTICAL, OperatorType.ADD, OperatorType.MULTIPLY);

    private final PlannerContext plannerContext;
    private final Session session;
    private final SymbolAllocator symbolAllocator;
    private final CharVarcharCoercion charVarcharCoercion;
    private final ComparisonPreimages preimages;
    // Resolves each projection, implementation, and cast once for the query
    private final FunctionPreimages functionPreimages;
    private final boolean functionPreimagesEnabled;
    private final Map<Expression, Expression> simplified = new IdentityHashMap<>();
    // An OR is only distributed when nothing else is combined with it, so its simplified form differs as a term
    private final Map<Expression, Expression> simplifiedTerms = new IdentityHashMap<>();

    ExpressionPipeline(PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
        this.charVarcharCoercion = getCharVarcharCoercion(session);
        this.preimages = new ComparisonPreimages(plannerContext);
        this.functionPreimages = preimages.newFunctionPreimages();
        this.functionPreimagesEnabled = isFunctionPreimagesEnabled(session);
    }

    /**
     * Simplifies an expression whose only use is to select the rows that it is true for.
     */
    Expression simplifyPredicate(Expression predicate)
    {
        List<Expression> conjuncts = extractConjuncts(predicate);
        if (conjuncts.stream().allMatch(conjunct -> matchNullSafeEquality(conjunct).isEmpty())) {
            return simplify(predicate);
        }
        return simplify(combineConjuncts(conjuncts.stream()
                .map(conjunct -> matchNullSafeEquality(conjunct).orElse(conjunct))
                .collect(toImmutableList())));
    }

    /**
     * Returns {@code a IS NOT DISTINCT FROM b} for {@code a = b OR (a IS NULL AND b IS NULL)}. For a null and a value, the
     * first one is false and the second one is null, so they are only the same as a predicate. The two parts of the OR have
     * to be found before it is distributed.
     */
    private Optional<Expression> matchNullSafeEquality(Expression predicate)
    {
        if (!(predicate instanceof Logical logical) || logical.operator() != OR || !isDeterministic(predicate)) {
            return Optional.empty();
        }
        List<Expression> disjuncts = extractDisjuncts(logical);
        if (disjuncts.size() != 2) {
            return Optional.empty();
        }
        for (Expression disjunct : disjuncts) {
            if (!(matchComparison(disjunct) instanceof Comparison.Equal(Expression left, Expression right))) {
                continue;
            }
            // Not a number is only equal to itself for IS NOT DISTINCT FROM, and so are arrays with the same nulls
            if (!areValuesEqualToThemselves(left.type()) || canNonNullValuesCompareNull(left.type())) {
                return Optional.empty();
            }
            Expression other = disjuncts.get(disjunct == disjuncts.getFirst() ? 1 : 0);
            if (ImmutableSet.copyOf(extractConjuncts(other)).equals(ImmutableSet.of(new IsNull(left), new IsNull(right)))) {
                return Optional.of(comparison(plannerContext.getMetadata(), charVarcharCoercion, IDENTICAL, left, right));
            }
        }
        return Optional.empty();
    }

    /**
     * Simplifies a whole expression of a plan node.
     */
    Expression simplify(Expression expression)
    {
        if (expression instanceof Reference || expression instanceof Constant) {
            return expression;
        }
        Expression result = simplified.get(expression);
        if (result != null) {
            return result;
        }
        result = simplifyTerm(expression);
        if (result instanceof Logical logical && logical.operator() == OR) {
            // An AND at the root lets each of its terms move on its own
            Expression distributed = PredicateNormalization.distributeIfPossible(logical);
            if (distributed != logical) {
                result = simplifyTerm(distributed);
            }
        }
        simplified.put(expression, result);
        simplified.put(result, result);
        return result;
    }

    private Expression simplifyTerm(Expression expression)
    {
        if (expression instanceof Reference || expression instanceof Constant) {
            return expression;
        }
        if (expression instanceof Logical logical && logical.operator() == AND) {
            ImmutableList.Builder<Expression> terms = ImmutableList.builder();
            for (Expression term : extractConjuncts(logical)) {
                Expression result = simplifiedTerms.get(term);
                if (result == null) {
                    result = simplifyTerm(term);
                    simplifiedTerms.put(term, result);
                    simplifiedTerms.put(result, result);
                }
                terms.add(result);
            }
            return combineConjuncts(terms.build());
        }

        Expression result = optimize(normalize(expression));
        Expression rewritten = ExpressionTreeRewriter.rewriteWith(new Rewriter(), result);
        if (rewritten != result) {
            result = optimize(normalize(rewritten));
        }
        return result;
    }

    private Expression normalize(Expression expression)
    {
        Contents contents = new Contents();
        contents.add(expression);
        if (contents.lambda) {
            expression = desugarLambdas(expression);
        }
        if (contents.negation) {
            expression = PredicateNormalization.pushDownNegations(plannerContext.getMetadata(), charVarcharCoercion, expression);
        }
        if (contents.logical || contents.negation) {
            expression = PredicateNormalization.normalizeOrExpression(PredicateNormalization.extractCommonPredicates(expression));
        }
        return expression;
    }

    private Expression optimize(Expression expression)
    {
        return plannerContext.getExpressionOptimizer().process(expression, session, symbolAllocator, ImmutableMap.of()).orElse(expression);
    }

    /**
     * Makes the captures of the lambda expressions explicit.
     */
    Expression desugarLambdas(Expression expression)
    {
        return LambdaCaptureDesugaringRewriter.rewrite(expression, symbolAllocator);
    }

    /**
     * Translates an expression that a connector returned.
     */
    Expression fromConnector(ConnectorExpression expression, Map<String, Symbol> variables)
    {
        Expression translated = ConnectorExpressionTranslator.translate(session, expression, plannerContext, variables, symbolAllocator);
        return simplify(desugarLambdas(translated));
    }

    /**
     * Which operators an expression contains
     */
    private static class Contents
    {
        private boolean logical;
        private boolean negation;
        private boolean lambda;

        private void add(Expression expression)
        {
            if (expression instanceof Logical) {
                logical = true;
            }
            else if (expression instanceof Call call && call.function().name().equals(NOT_NAME)) {
                negation = true;
            }
            else if (expression instanceof Lambda) {
                lambda = true;
            }
            for (Expression child : expression.children()) {
                add(child);
            }
        }
    }

    /**
     * Rewrites each part of an expression after its inputs.
     */
    private class Rewriter
            extends ExpressionRewriter<Void>
    {
        @Override
        protected Expression rewriteExpression(Expression node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            Expression rewritten = rewriteNode(treeRewriter.defaultRewrite(node, context));
            if (!functionPreimagesEnabled) {
                return rewritten;
            }
            // Fold comparison constants and fixed function parameters
            if (rewritten != node && !rewritten.children().isEmpty() && rewritten.children().stream().allMatch(Constant.class::isInstance)) {
                rewritten = optimize(rewritten);
            }
            return preimages.rewrite(session, functionPreimages, rewritten, symbolAllocator).orElse(rewritten);
        }
    }

    private Expression rewriteNode(Expression expression)
    {
        return switch (expression) {
            case Logical logical -> {
                List<Expression> predicates = extractPredicates(logical);
                Expression combined = combinePredicates(logical.operator(), predicates);
                yield combined.equals(logical) ? logical : combined;
            }
            case FieldReference reference -> readField(reference);
            case Cast(Row(List<Expression> items, _), RowType type, _) -> {
                ImmutableList.Builder<Expression> newItems = ImmutableList.builder();
                for (int i = 0; i < items.size(); i++) {
                    Expression item = items.get(i);
                    Type fieldType = type.getFields().get(i).getType();
                    newItems.add(item.type().equals(fieldType) ? item : cast(plannerContext.getTypeManager(), charVarcharCoercion, item, fieldType));
                }
                yield new Row(newItems.build(), type);
            }
            case Call call -> rewriteCall(call);
            default -> expression;
        };
    }

    /**
     * Rewrites {@code CAST(ROW(x, y) AS row(a type1, b type2)).a} to {@code CAST(x AS type1)}. The same is true for
     * {@code TRY_CAST}, unless the cast of another field could fail and make the whole row null.
     */
    private Expression readField(FieldReference node)
    {
        Expression base = node.base();
        Deque<Coercion> coercions = new ArrayDeque<>();
        while (base.type() instanceof RowType rowType) {
            boolean safe;
            Expression input;
            if (base instanceof Cast cast) {
                safe = false;
                input = cast.expression();
            }
            else if (base instanceof Call call && call.function().name().equals(TRY_CAST_NAME) && otherFieldsNeverFail(call.arguments().getFirst().type(), rowType, node.field())) {
                safe = true;
                input = call.arguments().getFirst();
            }
            else {
                break;
            }
            Type type = rowType.getFields().get(node.field()).getType();
            if (!(type instanceof UnknownType)) {
                coercions.push(new Coercion(type, safe));
            }
            base = input;
        }

        if (!(base instanceof Row row)) {
            return node;
        }
        Expression result = row.items().get(node.field());
        while (!coercions.isEmpty()) {
            Coercion coercion = coercions.pop();
            result = coercion.safe() ?
                    new Call(plannerContext.getMetadata().getCoercion(charVarcharCoercion, TRY_CAST_NAME, result.type(), coercion.type()), ImmutableList.of(result)) :
                    cast(plannerContext.getTypeManager(), charVarcharCoercion, result, coercion.type());
        }
        return result;
    }

    private boolean otherFieldsNeverFail(Type sourceType, RowType targetType, int field)
    {
        return sourceType instanceof RowType sourceRow && IntStream.range(0, targetType.getFields().size())
                .filter(i -> i != field)
                .allMatch(i -> plannerContext.getMetadata().getCoercion(
                        charVarcharCoercion,
                        sourceRow.getFields().get(i).getType(),
                        targetType.getFields().get(i).getType()).neverFails());
    }

    private record Coercion(Type type, boolean safe) {}

    private Expression rewriteCall(Call call)
    {
        List<Expression> arguments = call.arguments();
        if (arguments.size() == 2) {
            Expression left = arguments.get(0);
            Expression right = arguments.get(1);
            if (!(left instanceof Constant constant) || right instanceof Constant) {
                return call;
            }
            CatalogSchemaFunctionName name = call.function().name();
            if (name.equals(DATE_TRUNC_NAME)) {
                return isRedundantDateTrunc(constant, right.type()) ? right : call;
            }
            // Constants go to the right. The other comparisons have only one form.
            for (OperatorType operator : COMMUTATIVE_OPERATORS) {
                if (name.equals(builtinFunctionName(operator))) {
                    return new Call(
                            plannerContext.getMetadata().resolveOperator(charVarcharCoercion, operator, ImmutableList.of(right.type(), left.type())),
                            ImmutableList.of(right, left));
                }
            }
            return call;
        }
        if (arguments.size() == 1) {
            Expression argument = arguments.getFirst();
            if (call.function().name().equals(DATE_NAME) &&
                    (argument.type() instanceof TimestampType || argument.type() instanceof TimestampWithTimeZoneType || argument.type() instanceof VarcharType)) {
                // prefer `CAST(x as DATE)` to `date(x)`, so comparison preimages resolve the coercion metadata
                return new Cast(argument, DATE);
            }
            if (argument instanceof Call sort && call.function().name().equals(ARRAY_DISTINCT_NAME) && sort.function().name().equals(ARRAY_SORT_NAME) && sort.arguments().size() == 1) {
                return sortAfterDistinct(sort);
            }
        }
        return call;
    }

    /**
     * Sorts only the distinct elements of an array. The default sort keeps equal elements in the order of the array, so the
     * first one of them stays. A comparator can order equal elements that are not the same, like 0.0 and -0.0, or fail for them.
     */
    private Expression sortAfterDistinct(Call sort)
    {
        Type type = sort.function().signature().getArgumentTypes().getFirst();
        return BuiltinFunctionCallBuilder.resolve(plannerContext.getMetadata(), charVarcharCoercion)
                .setName(ArraySortFunction.NAME)
                .addArgument(type, BuiltinFunctionCallBuilder.resolve(plannerContext.getMetadata(), charVarcharCoercion)
                        .setName(ArrayDistinctFunction.NAME)
                        .addArgument(type, sort.arguments().getFirst())
                        .build())
                .build();
    }

    private static boolean isRedundantDateTrunc(Constant unit, Type type)
    {
        if (!(unit.type() instanceof VarcharType) || unit.value() == null) {
            return false;
        }
        String unitName = ((Slice) unit.value()).toStringUtf8().toLowerCase(ENGLISH);
        return switch (type) {
            case DateType _ -> unitName.equals("day");
            case TimestampType timestampType -> isRedundantForPrecision(unitName, timestampType.getPrecision());
            case TimestampWithTimeZoneType timestampType -> isRedundantForPrecision(unitName, timestampType.getPrecision());
            case TimeType timeType -> isRedundantForPrecision(unitName, timeType.getPrecision());
            case TimeWithTimeZoneType timeType -> isRedundantForPrecision(unitName, timeType.getPrecision());
            default -> false;
        };
    }

    private static boolean isRedundantForPrecision(String unit, int precision)
    {
        return switch (unit) {
            case "millisecond" -> precision <= 3;
            // for timestamp with time zone, truncation happens in the value's zone; this assumes zone offsets
            // are whole seconds, as java.time does (ZoneOffset has second precision)
            case "second" -> precision == 0;
            default -> false;
        };
    }
}
