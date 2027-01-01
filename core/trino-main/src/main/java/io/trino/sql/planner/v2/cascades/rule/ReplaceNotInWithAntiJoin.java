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
package io.trino.sql.planner.v2.cascades.rule;

import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.IrExpressions.canNonNullValuesCompareNull;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areValuesEqualToThemselves;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;

/**
 * Computes {@code NOT IN} with a plain anti join when neither side of it can be null:
 * <pre>
 *     filter (NOT match)                         project (match := FALSE)
 *       match := id IN order_id                    customer left anti join on id = order_id
 *         customer                         -->       customer
 *         orders                                     orders
 * </pre>
 * A null makes the result of {@code NOT IN} unknown instead of true. The operator for {@code IN} has to look for one in the subquery,
 * and sends it to every task. Without nulls, a row passes exactly when it has no match. An anti join can also hash the
 * smaller of its two sides.
 */
final class ReplaceNotInWithAntiJoin
        implements TransformationRule<LogicalFilter>
{
    private static final CatalogSchemaFunctionName NOT = builtinFunctionName(NOT_FUNCTION_NAME);

    @Override
    public Class<LogicalFilter> operatorType()
    {
        return LogicalFilter.class;
    }

    @Override
    public boolean isEnabled(CascadesSettings settings)
    {
        return settings.directSemiJoins();
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalFilter> match, RuleContext context)
    {
        List<Expression> conjuncts = extractConjuncts(match.operator().predicate());
        return context.matches(match.input(), LogicalMarkIn.class)
                .filter(markIn -> conjuncts.stream().anyMatch(conjunct -> isNotMatched(conjunct, context.symbols().symbol(markIn.operator().match()))))
                .filter(markIn -> isNullFree(markIn, context))
                .map(markIn -> antiJoin(conjuncts, markIn, context))
                .collect(toImmutableList());
    }

    private static boolean isNotMatched(Expression conjunct, Symbol match)
    {
        return conjunct instanceof Call call &&
                call.function().name().equals(NOT) &&
                call.arguments().getFirst() instanceof Reference reference &&
                Symbol.from(reference).equals(match);
    }

    /**
     * Returns whether each value matches or does not match, and the anti join agrees. {@code IN} finds a NaN, which is
     * not equal to itself.
     */
    private static boolean isNullFree(Match<LogicalMarkIn> match, RuleContext context)
    {
        LogicalMarkIn markIn = match.operator();
        Type type = context.symbols().symbol(markIn.sourceKey()).type();
        return !canNonNullValuesCompareNull(type) &&
                areValuesEqualToThemselves(type) &&
                match.input(0).properties().constraints().isNonNull(markIn.sourceKey()) &&
                match.input(1).properties().constraints().isNonNull(markIn.filteringSourceKey());
    }

    private static LogicalPlan antiJoin(List<Expression> conjuncts, Match<LogicalMarkIn> match, RuleContext context)
    {
        LogicalMarkIn markIn = match.operator();
        Symbol matchSymbol = context.symbols().symbol(markIn.match());
        SymbolSet sourceSymbols = match.input(0).properties().outputSymbols();
        LogicalPlan result = plan(
                // Something above can still use the result of the comparison
                new LogicalProject(Assignments.builder()
                        .putIdentities(context.symbols().symbols(sourceSymbols))
                        .put(matchSymbol, FALSE)
                        .build()),
                plan(
                        new LogicalJoin(
                                LEFT_ANTI,
                                IntImmutableList.of(markIn.sourceKey()),
                                IntImmutableList.of(markIn.filteringSourceKey()),
                                Optional.empty(),
                                sourceSymbols,
                                false),
                        match.input(0),
                        match.input(1)));
        List<Expression> otherConjuncts = conjuncts.stream()
                .filter(conjunct -> !isNotMatched(conjunct, matchSymbol))
                .collect(toImmutableList());
        return otherConjuncts.isEmpty() ? result : plan(new LogicalFilter(and(otherConjuncts)), result);
    }
}
