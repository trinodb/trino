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

import com.microsoft.z3.BitVecExpr;
import com.microsoft.z3.BitVecSort;
import com.microsoft.z3.BoolExpr;
import com.microsoft.z3.BoolSort;
import com.microsoft.z3.Context;
import com.microsoft.z3.Expr;
import com.microsoft.z3.Sort;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.type.UnknownType.UNKNOWN;

/**
 * Builds the formulas of a proof. Numbers have few bits, so that the solver can decide every formula. Nothing here models that
 * a sum is out of range, so the columns must only have values that are far away from that.
 */
final class Formulas
{
    private static final int BITS = 12;
    // Enough for a few values that are equal, different, in any order, and zero
    private static final int COLUMN_BITS = 3;

    private final Context context;
    private final BoolExpr trueFormula;
    private final BoolExpr falseFormula;
    private final List<BoolExpr> assumptions = new ArrayList<>();

    Formulas(Context context)
    {
        this.context = context;
        this.trueFormula = context.mkTrue();
        this.falseFormula = context.mkFalse();
    }

    public BoolExpr constant(boolean value)
    {
        return value ? trueFormula : falseFormula;
    }

    public BitVecExpr number(long value)
    {
        checkArgument(Math.abs(value) < 1L << (BITS - 2), "number is too large for a proof: %s", value);
        return context.mkBV(value, BITS);
    }

    /**
     * Returns a formula that can have any value. The proof has to hold for all of them.
     */
    public BoolExpr anyBoolean(String name)
    {
        return (BoolExpr) context.mkFreshConst(name, context.getBoolSort());
    }

    public Expr<?> any(String name, Sort sort)
    {
        return context.mkFreshConst(name, sort);
    }

    public Expr<?> any(String name, Type type)
    {
        return any(name, sort(type));
    }

    /**
     * Returns a value of a table. It has fewer bits, so that the sum of all rows is not out of range.
     */
    public Expr<?> anyColumnValue(String name, Type type)
    {
        if (sort(type) instanceof BitVecSort) {
            return context.mkSignExt(BITS - COLUMN_BITS, (BitVecExpr) context.mkFreshConst(name, context.mkBitVecSort(COLUMN_BITS)));
        }
        return any(name, type);
    }

    public Expr<?> defaultValue(Type type)
    {
        return sort(type) instanceof BoolSort ? falseFormula : number(0);
    }

    public Sort sort(Type type)
    {
        if (type.equals(BOOLEAN)) {
            return context.getBoolSort();
        }
        // The type of a NULL without any other type
        if (type.equals(BIGINT) || type.equals(INTEGER) || type.equals(UNKNOWN)) {
            return context.mkBitVecSort(BITS);
        }
        if (type instanceof RowType row && row.getTypeParameters().size() == 1) {
            // The operands of IN. A comparison of two of them has the same result as the comparison of their fields.
            return sort(row.getTypeParameters().getFirst());
        }
        throw new UnsupportedPlanException("type " + type);
    }

    /**
     * Restricts the free formulas to what can happen
     */
    public void assume(BoolExpr formula)
    {
        assumptions.add(formula);
    }

    public List<BoolExpr> assumptions()
    {
        return assumptions;
    }

    public BoolExpr not(BoolExpr formula)
    {
        if (formula.isTrue()) {
            return falseFormula;
        }
        if (formula.isFalse()) {
            return trueFormula;
        }
        return context.mkNot(formula);
    }

    public BoolExpr and(BoolExpr... formulas)
    {
        return and(List.of(formulas));
    }

    public BoolExpr and(Collection<BoolExpr> formulas)
    {
        List<BoolExpr> terms = new ArrayList<>();
        for (BoolExpr formula : formulas) {
            if (formula.isFalse()) {
                return falseFormula;
            }
            if (!formula.isTrue()) {
                terms.add(formula);
            }
        }
        return switch (terms.size()) {
            case 0 -> trueFormula;
            case 1 -> terms.getFirst();
            default -> context.mkAnd(terms.toArray(BoolExpr[]::new));
        };
    }

    public BoolExpr or(BoolExpr... formulas)
    {
        return or(List.of(formulas));
    }

    public BoolExpr or(Collection<BoolExpr> formulas)
    {
        List<BoolExpr> terms = new ArrayList<>();
        for (BoolExpr formula : formulas) {
            if (formula.isTrue()) {
                return trueFormula;
            }
            if (!formula.isFalse()) {
                terms.add(formula);
            }
        }
        return switch (terms.size()) {
            case 0 -> falseFormula;
            case 1 -> terms.getFirst();
            default -> context.mkOr(terms.toArray(BoolExpr[]::new));
        };
    }

    public BoolExpr implies(BoolExpr condition, BoolExpr formula)
    {
        return or(not(condition), formula);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    public Expr<?> ifThenElse(BoolExpr condition, Expr<?> trueValue, Expr<?> falseValue)
    {
        if (condition.isTrue() || trueValue.equals(falseValue)) {
            return trueValue;
        }
        if (condition.isFalse()) {
            return falseValue;
        }
        return context.mkITE(condition, (Expr) trueValue, (Expr) falseValue);
    }

    public BoolExpr equal(Expr<?> left, Expr<?> right)
    {
        return left.equals(right) ? trueFormula : context.mkEq(left, right);
    }

    public BoolExpr lessThan(Expr<?> left, Expr<?> right)
    {
        if (left instanceof BoolExpr leftBoolean) {
            return and(not(leftBoolean), (BoolExpr) right);
        }
        return context.mkBVSLT((BitVecExpr) left, (BitVecExpr) right);
    }

    public BitVecExpr add(Expr<?> left, Expr<?> right)
    {
        return context.mkBVAdd((BitVecExpr) left, (BitVecExpr) right);
    }

    public BitVecExpr subtract(Expr<?> left, Expr<?> right)
    {
        return context.mkBVSub((BitVecExpr) left, (BitVecExpr) right);
    }

    public BitVecExpr multiply(Expr<?> left, Expr<?> right)
    {
        return context.mkBVMul((BitVecExpr) left, (BitVecExpr) right);
    }

    public BitVecExpr divide(Expr<?> left, Expr<?> right)
    {
        return context.mkBVSDiv((BitVecExpr) left, (BitVecExpr) right);
    }

    public BitVecExpr modulo(Expr<?> left, Expr<?> right)
    {
        return context.mkBVSRem((BitVecExpr) left, (BitVecExpr) right);
    }

    /**
     * Returns the sum of the values whose condition is true
     */
    public BitVecExpr sum(List<BoolExpr> conditions, List<? extends Expr<?>> values)
    {
        BitVecExpr sum = null;
        for (int i = 0; i < conditions.size(); i++) {
            if (conditions.get(i).isFalse()) {
                continue;
            }
            BitVecExpr term = (BitVecExpr) ifThenElse(conditions.get(i), values.get(i), number(0));
            sum = sum == null ? term : context.mkBVAdd(sum, term);
        }
        return sum == null ? number(0) : sum;
    }

    /**
     * Returns how many of the conditions are true
     */
    public BitVecExpr count(List<BoolExpr> conditions)
    {
        return sum(conditions, conditions.stream().map(_ -> number(1)).toList());
    }
}
