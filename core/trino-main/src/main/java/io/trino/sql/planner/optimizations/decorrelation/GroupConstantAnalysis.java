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

package io.trino.sql.planner.optimizations.decorrelation;

import com.google.common.collect.Sets;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.type.TypeCoercion;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.type.TypeUtils.equalValuesAreIndistinguishable;

/// Group-constant analysis: which right-side columns are pinned to a single value within every
/// correlation group by the equality conjuncts of a join condition. Extending grouping or dedup
/// keys below a join is sound exactly for these columns; an injective cast of a bare reference
/// pins like the reference itself.
public final class GroupConstantAnalysis
{
    private GroupConstantAnalysis() {}

    /// Base-side symbols that an equality conjunct of the join condition equates to an expression
    /// of the input side only — constant within each outer row's matched subset (legacy
    /// `PlanNodeDecorrelator`'s constant-symbol rule).
    ///
    /// A column whose equal values can still be told apart, such as `0.0` and `-0.0`, is pinned only
    /// when every conjunct that uses it pins it: any other use could tell its equal values apart.
    public static Set<Symbol> groupConstantSymbols(Expression condition, Set<Symbol> rightSymbols, TypeCoercion typeCoercion)
    {
        Set<Symbol> constants = new HashSet<>();
        Set<Symbol> otherwiseUsed = new HashSet<>();
        for (Expression conjunct : extractConjuncts(condition)) {
            Set<Symbol> pinned = new HashSet<>();
            if (matchComparison(conjunct) instanceof Comparison.Equal(Expression left, Expression right)) {
                equatedRightSymbol(left, right, rightSymbols, typeCoercion).ifPresent(pinned::add);
                equatedRightSymbol(right, left, rightSymbols, typeCoercion).ifPresent(pinned::add);
            }
            constants.addAll(pinned);
            if (pinned.isEmpty()) {
                otherwiseUsed.addAll(SymbolsExtractor.extractUnique(conjunct));
            }
        }
        return constants.stream()
                .filter(symbol -> equalValuesAreIndistinguishable(symbol.type()) || !otherwiseUsed.contains(symbol))
                .collect(toImmutableSet());
    }

    private static Optional<Symbol> equatedRightSymbol(Expression side, Expression otherSide, Set<Symbol> rightSymbols, TypeCoercion typeCoercion)
    {
        Expression candidate = side;
        // An injective cast pins its source symbol just as well: equality on the cast value fixes
        // the source value within each outer row's matched set (mirrors legacy
        // PlanNodeDecorrelator's isSimpleInjectiveCast).
        if (candidate instanceof Cast cast
                && cast.expression() instanceof Reference reference
                && isInjective(typeCoercion, Symbol.from(reference).type(), cast.type())) {
            candidate = cast.expression();
        }
        if (candidate instanceof Reference reference
                && rightSymbols.contains(Symbol.from(reference))
                && Sets.intersection(SymbolsExtractor.extractUnique(otherSide), rightSymbols).isEmpty()
                // A non-deterministic equating expression (`t.c = o.k + random()`) is re-sampled
                // per joined row, so it pins nothing — legacy's isConstant has the same clause.
                && DeterminismEvaluator.isDeterministic(otherSide)) {
            return Optional.of(Symbol.from(reference));
        }
        return Optional.empty();
    }

    /// Whether the coercion maps distinct values to distinct values, including the elements, keys and
    /// fields of structural values: `ARRAY(BIGINT)` to `ARRAY(DOUBLE)` maps `ARRAY[9007199254740992]`
    /// and `ARRAY[9007199254740993]` to the same value.
    private static boolean isInjective(TypeCoercion typeCoercion, Type source, Type result)
    {
        if (!typeCoercion.isInjectiveCoercion(source, result)) {
            return false;
        }
        return switch (source) {
            case ArrayType array when result instanceof ArrayType resultArray -> isInjective(typeCoercion, array.getElementType(), resultArray.getElementType());
            case MapType map when result instanceof MapType resultMap -> isInjective(typeCoercion, map.getKeyType(), resultMap.getKeyType())
                    && isInjective(typeCoercion, map.getValueType(), resultMap.getValueType());
            case RowType row when result instanceof RowType resultRow -> row.getFields().size() == resultRow.getFields().size()
                    && IntStream.range(0, row.getFields().size())
                    .allMatch(i -> isInjective(typeCoercion, row.getFields().get(i).getType(), resultRow.getFields().get(i).getType()));
            case ArrayType _, MapType _, RowType _ -> false;
            default -> true;
        };
    }
}
