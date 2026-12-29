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
package io.trino.sql.planner;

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
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import jakarta.annotation.Nullable;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * Determines whether a given Expression is deterministic
 */
public final class DeterminismEvaluator
{
    @Nullable
    private Map<Expression, Boolean> cache;

    private DeterminismEvaluator() {}

    /// Returns a single-threaded evaluator that memoizes determinism results by expression identity.
    public static DeterminismEvaluator caching()
    {
        return new DeterminismEvaluator();
    }

    public static boolean isDeterministic(Expression expression)
    {
        return isDeterministic(expression, null);
    }

    public boolean evaluate(Expression expression)
    {
        if (cache == null) {
            if (expression instanceof Constant || expression instanceof Reference) {
                return true;
            }
            cache = new IdentityHashMap<>();
        }
        return isDeterministic(expression, cache);
    }

    private static boolean isDeterministic(Expression expression, @Nullable Map<Expression, Boolean> cache)
    {
        if (cache != null) {
            Boolean cached = cache.get(expression);
            if (cached != null) {
                return cached;
            }
        }

        boolean result;
        switch (expression) {
            case Constant _, Reference _ -> {
                return true;
            }
            case Call call -> result = call.function().deterministic() && allDeterministic(call.arguments(), cache);
            case Logical logical -> result = allDeterministic(logical.terms(), cache);
            case Cast cast -> result = isDeterministic(cast.expression(), cache);
            case IsNull isNull -> result = isDeterministic(isNull.value(), cache);
            case FieldReference reference -> result = isDeterministic(reference.base(), cache);
            case Coalesce coalesce -> result = allDeterministic(coalesce.operands(), cache);
            case Array array -> result = allDeterministic(array.elements(), cache);
            case Row row -> result = allDeterministic(row.items(), cache);
            case Lambda lambda -> result = isDeterministic(lambda.body(), cache);
            case In in -> result = isDeterministic(in.value(), cache) && allDeterministic(in.valueList(), cache);
            case Bind bind -> result = allDeterministic(bind.values(), cache) && isDeterministic(bind.function(), cache);
            case Let let -> result = isDeterministic(let.value(), cache) && isDeterministic(let.body(), cache);
            case Case caseExpression -> result = isCaseDeterministic(caseExpression, cache);
            case Match match -> result = isMatchDeterministic(match, cache);
        }

        if (cache != null) {
            cache.put(expression, result);
        }
        return result;
    }

    private static boolean isCaseDeterministic(Case caseExpression, @Nullable Map<Expression, Boolean> cache)
    {
        for (WhenClause clause : caseExpression.whenClauses()) {
            if (!isDeterministic(clause.operand(), cache) || !isDeterministic(clause.result(), cache)) {
                return false;
            }
        }
        return isDeterministic(caseExpression.defaultValue(), cache);
    }

    private static boolean isMatchDeterministic(Match match, @Nullable Map<Expression, Boolean> cache)
    {
        if (!isDeterministic(match.operand(), cache)) {
            return false;
        }
        for (MatchClause clause : match.clauses()) {
            if (!isDeterministic(clause.predicate(), cache) || !isDeterministic(clause.result(), cache)) {
                return false;
            }
        }
        return isDeterministic(match.defaultValue(), cache);
    }

    private static boolean allDeterministic(List<Expression> expressions, @Nullable Map<Expression, Boolean> cache)
    {
        for (int i = 0; i < expressions.size(); i++) {
            if (!isDeterministic(expressions.get(i), cache)) {
                return false;
            }
        }
        return true;
    }
}
