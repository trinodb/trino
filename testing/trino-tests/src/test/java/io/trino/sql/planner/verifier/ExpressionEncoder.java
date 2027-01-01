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
package io.trino.sql.planner.verifier;

import com.microsoft.z3.BoolExpr;
import com.microsoft.z3.Expr;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.metadata.OperatorNameUtil.isOperatorName;
import static io.trino.metadata.OperatorNameUtil.unmangleOperator;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.sql.DynamicFilters.isDynamicFilterFunction;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static io.trino.type.UnknownType.UNKNOWN;

/**
 * Translates an expression into formulas for its value, for whether it is null, and for whether it fails.
 * <p>
 * The terms of {@code AND} and {@code OR} can be evaluated in any order, so such a condition fails if any of its terms does.
 * {@code CASE}, {@code IF} and {@code COALESCE} only fail for the operands that they need, and {@code TRY} never fails.
 */
final class ExpressionEncoder
{
    private final Formulas formulas;

    ExpressionEncoder(Formulas formulas)
    {
        this.formulas = formulas;
    }

    public SymbolicValue encode(Expression expression, Map<Symbol, SymbolicValue> row)
    {
        return switch (expression) {
            case Constant constant -> encodeConstant(constant);
            case Reference reference -> {
                SymbolicValue value = row.get(Symbol.from(reference));
                if (value == null) {
                    throw new IllegalArgumentException("No column %s in %s".formatted(reference, row.keySet()));
                }
                yield value;
            }
            case Logical(Logical.Operator operator, List<Expression> terms) -> encodeLogical(operator, terms, row);
            case Row(List<Expression> items, _) when items.size() == 1 -> encode(items.getFirst(), row);
            case FieldReference(Expression base, _) when base.type() instanceof RowType type && type.getFields().size() == 1 -> encode(base, row);
            case IsNull(Expression value) when value.type() instanceof RowType -> throw new UnsupportedPlanException(expression.toString());
            case IsNull(Expression value) -> {
                SymbolicValue operand = encode(value, row);
                yield new SymbolicValue(operand.isNull(), formulas.constant(false), operand.fails());
            }
            case Coalesce(List<Expression> operands) -> {
                SymbolicValue result = encode(operands.getLast(), row);
                for (Expression operand : operands.reversed().subList(1, operands.size())) {
                    SymbolicValue value = encode(operand, row);
                    result = withFailure(value.fails(), choose(value.isNull(), result, value));
                }
                yield result;
            }
            case Case(List<WhenClause> clauses, Expression defaultValue) -> {
                SymbolicValue result = encode(defaultValue, row);
                for (WhenClause clause : clauses.reversed()) {
                    SymbolicValue condition = encode(clause.operand(), row);
                    result = withFailure(condition.fails(), choose(condition.isTrue(formulas), encode(clause.result(), row), result));
                }
                yield result;
            }
            case Match(Expression operand, List<MatchClause> clauses, Expression defaultValue) -> {
                SymbolicValue value = encode(operand, row);
                SymbolicValue result = encode(defaultValue, row);
                for (MatchClause clause : clauses.reversed()) {
                    Map<Symbol, SymbolicValue> clauseRow = clause.bind() == null ? row : withCaptures(row, clause.bind().values(), clause.lambda());
                    SymbolicValue condition = encode(clause.lambda().body(), with(clauseRow, clause.lambda().arguments().getLast(), value));
                    result = withFailure(condition.fails(), choose(condition.isTrue(formulas), encode(clause.result(), row), result));
                }
                yield withFailure(value.fails(), result);
            }
            case In(Expression value, List<Expression> valueList) -> {
                SymbolicValue operand = encode(value, row);
                SymbolicValue result = new SymbolicValue(formulas.constant(false), formulas.constant(false), formulas.constant(false));
                for (Expression item : valueList.reversed()) {
                    SymbolicValue equal = equal(operand, encode(item, row));
                    result = or(equal, result);
                }
                yield withFailure(operand.fails(), result);
            }
            case Let(Symbol name, Expression value, Expression body) -> {
                SymbolicValue bound = encode(value, row);
                yield withFailure(bound.fails(), encode(body, with(row, name, bound)));
            }
            case Cast(Expression value, var type, _) -> {
                if (value.type().equals(UNKNOWN)) {
                    yield new SymbolicValue(formulas.defaultValue(type), formulas.constant(true), formulas.constant(false));
                }
                // All supported types of numbers have the same formulas
                if (!formulas.sort(type).equals(formulas.sort(value.type()))) {
                    throw new UnsupportedPlanException("cast from %s to %s".formatted(value.type(), type));
                }
                yield encode(value, row);
            }
            case Call call -> encodeCall(call, row);
            case Array _, Bind _, FieldReference _, Lambda _, Row _ -> throw new UnsupportedPlanException(expression.toString());
        };
    }

    private SymbolicValue encodeConstant(Constant constant)
    {
        Expr<?> value = switch (constant.value()) {
            case null -> formulas.defaultValue(constant.type());
            case Boolean condition -> formulas.constant(condition);
            case Long number -> formulas.number(number);
            default -> throw new UnsupportedPlanException("constant " + constant);
        };
        if (!value.getSort().equals(formulas.sort(constant.type()))) {
            throw new UnsupportedPlanException("constant " + constant);
        }
        return new SymbolicValue(value, formulas.constant(constant.value() == null), formulas.constant(false));
    }

    private SymbolicValue encodeLogical(Logical.Operator operator, List<Expression> terms, Map<Symbol, SymbolicValue> row)
    {
        SymbolicValue result = null;
        for (Expression term : terms.reversed()) {
            SymbolicValue value = encode(term, row);
            if (result == null) {
                result = value;
                continue;
            }
            result = switch (operator) {
                case AND -> not(or(not(value), not(result)));
                case OR -> or(value, result);
            };
        }
        return result;
    }

    private SymbolicValue not(SymbolicValue value)
    {
        return new SymbolicValue(formulas.not((BoolExpr) value.value()), value.isNull(), value.fails());
    }

    private SymbolicValue or(SymbolicValue first, SymbolicValue second)
    {
        BoolExpr isTrue = formulas.or(
                formulas.and(formulas.not(first.isNull()), (BoolExpr) first.value()),
                formulas.and(formulas.not(second.isNull()), (BoolExpr) second.value()));
        return new SymbolicValue(
                isTrue,
                formulas.and(formulas.not(isTrue), formulas.or(first.isNull(), second.isNull())),
                formulas.or(first.fails(), second.fails()));
    }

    private SymbolicValue encodeCall(Call call, Map<Symbol, SymbolicValue> row)
    {
        if (matchComparison(call) instanceof Comparison comparison) {
            SymbolicValue left = encode(comparison.left(), row);
            SymbolicValue right = encode(comparison.right(), row);
            return switch (comparison) {
                case Comparison.Equal _ -> equal(left, right);
                case Comparison.NotEqual _ -> not(equal(left, right));
                case Comparison.LessThan _ -> ofOperands(left, right, formulas.lessThan(left.value(), right.value()));
                case Comparison.LessThanOrEqual _ -> ofOperands(left, right, formulas.not(formulas.lessThan(right.value(), left.value())));
                case Comparison.Identical _ -> new SymbolicValue(left.isIdentical(right, formulas), formulas.constant(false), formulas.or(left.fails(), right.fails()));
            };
        }

        ResolvedFunction function = call.function();
        List<Expression> arguments = call.arguments();
        if (isDynamicFilterFunction(function.name())) {
            // Only drops rows that have no match in a join above it
            return new SymbolicValue(formulas.constant(true), formulas.constant(false), formulas.constant(false));
        }
        if (!isBuiltinFunctionName(function.name())) {
            throw new UnsupportedPlanException("function " + function.name());
        }
        String name = function.name().functionName();
        if (name.equals(NOT_FUNCTION_NAME)) {
            return not(encode(arguments.getFirst(), row));
        }
        if (name.equals(TRY_FUNCTION_NAME)) {
            SymbolicValue value = switch (arguments.getFirst()) {
                case Lambda lambda -> encode(lambda.body(), row);
                case Bind(List<Expression> values, Lambda lambda) -> encode(lambda.body(), withCaptures(row, values, lambda));
                default -> throw new UnsupportedPlanException("argument of TRY");
            };
            return new SymbolicValue(value.value(), formulas.or(value.isNull(), value.fails()), formulas.constant(false));
        }
        if (name.equals("greatest") || name.equals("least")) {
            return encodeExtreme(arguments, row, name.equals("greatest"));
        }
        if (isOperatorName(name)) {
            return encodeArithmetic(unmangleOperator(name), arguments.stream().map(argument -> encode(argument, row)).toList());
        }
        throw new UnsupportedPlanException("function " + name);
    }

    /**
     * The first parameters of a lambda expression are for the values that it captures
     */
    private Map<Symbol, SymbolicValue> withCaptures(Map<Symbol, SymbolicValue> row, List<Expression> values, Lambda lambda)
    {
        Map<Symbol, SymbolicValue> result = row;
        for (int i = 0; i < values.size(); i++) {
            result = with(result, lambda.arguments().get(i), encode(values.get(i), row));
        }
        return result;
    }

    private SymbolicValue encodeArithmetic(OperatorType operator, List<SymbolicValue> operands)
    {
        SymbolicValue left = operands.getFirst();
        SymbolicValue right = operands.getLast();
        return switch (operator) {
            case NEGATION -> new SymbolicValue(formulas.subtract(formulas.number(0), left.value()), left.isNull(), left.fails());
            case ADD -> ofOperands(left, right, formulas.add(left.value(), right.value()));
            case SUBTRACT -> ofOperands(left, right, formulas.subtract(left.value(), right.value()));
            case MULTIPLY -> ofOperands(left, right, formulas.multiply(left.value(), right.value()));
            case DIVIDE -> withFailure(dividesByZero(left, right), ofOperands(left, right, formulas.divide(left.value(), right.value())));
            case MODULO -> withFailure(dividesByZero(left, right), ofOperands(left, right, formulas.modulo(left.value(), right.value())));
            default -> throw new UnsupportedPlanException("operator " + operator);
        };
    }

    private BoolExpr dividesByZero(SymbolicValue dividend, SymbolicValue divisor)
    {
        return formulas.and(formulas.not(dividend.isNull()), formulas.not(divisor.isNull()), formulas.equal(divisor.value(), formulas.number(0)));
    }

    private SymbolicValue encodeExtreme(List<Expression> arguments, Map<Symbol, SymbolicValue> row, boolean greatest)
    {
        SymbolicValue result = encode(arguments.getFirst(), row);
        for (Expression argument : arguments.subList(1, arguments.size())) {
            SymbolicValue value = encode(argument, row);
            BoolExpr isSmaller = formulas.lessThan(value.value(), result.value());
            result = ofOperands(result, value, formulas.ifThenElse(greatest ? isSmaller : formulas.not(isSmaller), result.value(), value.value()));
        }
        return result;
    }

    SymbolicValue equal(SymbolicValue left, SymbolicValue right)
    {
        return ofOperands(left, right, formulas.equal(left.value(), right.value()));
    }

    SymbolicValue lessThan(SymbolicValue left, SymbolicValue right)
    {
        return ofOperands(left, right, formulas.lessThan(left.value(), right.value()));
    }

    /**
     * Returns the result of a function that evaluates both operands, and is null if one of them is
     */
    private SymbolicValue ofOperands(SymbolicValue left, SymbolicValue right, Expr<?> value)
    {
        return new SymbolicValue(value, formulas.or(left.isNull(), right.isNull()), formulas.or(left.fails(), right.fails()));
    }

    SymbolicValue choose(BoolExpr condition, SymbolicValue trueValue, SymbolicValue falseValue)
    {
        return new SymbolicValue(
                formulas.ifThenElse(condition, trueValue.value(), falseValue.value()),
                (BoolExpr) formulas.ifThenElse(condition, trueValue.isNull(), falseValue.isNull()),
                (BoolExpr) formulas.ifThenElse(condition, trueValue.fails(), falseValue.fails()));
    }

    private SymbolicValue withFailure(BoolExpr fails, SymbolicValue value)
    {
        return new SymbolicValue(value.value(), value.isNull(), formulas.or(fails, value.fails()));
    }

    static Map<Symbol, SymbolicValue> with(Map<Symbol, SymbolicValue> row, Symbol symbol, SymbolicValue value)
    {
        Map<Symbol, SymbolicValue> result = new HashMap<>(row);
        result.put(symbol, value);
        return result;
    }

    /**
     * Returns whether an operand that the expression evaluates fails for a row that is there
     */
    BoolExpr anyFails(List<BoolExpr> present, List<SymbolicValue> values)
    {
        List<BoolExpr> failures = new ArrayList<>();
        for (int i = 0; i < present.size(); i++) {
            failures.add(formulas.and(present.get(i), values.get(i).fails()));
        }
        return formulas.or(failures);
    }
}
