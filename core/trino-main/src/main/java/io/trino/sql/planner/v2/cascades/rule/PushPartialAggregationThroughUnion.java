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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;

/**
 * Runs the partial step of an aggregation on every input of a union. This by itself saves nothing, but each
 * of the inputs can then find a better place for it, such as below a join.
 */
final class PushPartialAggregationThroughUnion
        implements TransformationRule<LogicalAggregation>
{
    @Override
    public Class<LogicalAggregation> operatorType()
    {
        return LogicalAggregation.class;
    }

    @Override
    public boolean isEnabled(CascadesSettings settings)
    {
        // This only pays off if the step can then move below a join, so the same property turns it off
        return settings.partialAggregationThroughJoin();
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalAggregation> match, RuleContext context)
    {
        LogicalAggregation aggregation = match.operator();
        // Without keys, each input would return a row even if it is empty
        if (aggregation.step() != PARTIAL || aggregation.groupingSetCount() > 1 || aggregation.groupingKeys().isEmpty()) {
            return ImmutableList.of();
        }
        return context.matchesBelowProjection(match.input(), LogicalUnion.class)
                .map(union -> pushDown(aggregation, union.assignments(), union.match(), context))
                .collect(toImmutableList());
    }

    /**
     * @param assignments what is computed between the union and the aggregation
     */
    private static LogicalPlan pushDown(LogicalAggregation aggregation, Assignments assignments, Match<LogicalUnion> match, RuleContext context)
    {
        SymbolTable symbols = context.symbols();
        LogicalUnion union = match.operator();
        List<Symbol> output = ImmutableList.<Symbol>builder()
                .addAll(symbols.symbols(aggregation.groupingKeys()))
                .addAll(aggregation.aggregations().keySet())
                .build();
        ImmutableList.Builder<LogicalPlan> inputs = ImmutableList.builder();
        ImmutableList.Builder<IntImmutableList> inputSymbols = ImmutableList.builder();
        for (int i = 0; i < match.inputs().size(); i++) {
            // The columns of the union, in terms of this input
            Map<Symbol, Expression> columns = new HashMap<>();
            for (int column = 0; column < union.output().size(); column++) {
                columns.put(symbols.symbol(union.output().getInt(column)), symbols.symbol(union.inputSymbols().get(i).getInt(column)).toSymbolReference());
            }
            Map<Symbol, Symbol> names = new HashMap<>();
            Assignments.Builder computed = Assignments.builder();
            for (Symbol symbol : inputSymbols(aggregation, symbols)) {
                Expression value = inlineSymbols(columns, assignments.assignments().getOrDefault(symbol, symbol.toSymbolReference()));
                Symbol name = value instanceof Reference reference ? Symbol.from(reference) : context.symbolAllocator().newSymbol(symbol);
                names.put(symbol, name);
                computed.put(name, value);
            }
            aggregation.aggregations().keySet().forEach(symbol -> names.put(symbol, context.symbolAllocator().newSymbol(symbol)));

            Assignments projection = computed.build();
            LogicalPlan input = projection.isIdentity() ? match.input(i) : plan(new LogicalProject(projection), match.input(i));
            inputs.add(plan(rename(aggregation, names, symbols), input));
            inputSymbols.add(symbols.ids(Lists.transform(output, names::get)));
        }
        return plan(new LogicalUnion(symbols.ids(output), inputSymbols.build(), union.singleCatalog()), inputs.build());
    }

    private static Set<Symbol> inputSymbols(LogicalAggregation aggregation, SymbolTable symbols)
    {
        return Stream.concat(
                        symbols.symbols(aggregation.groupingKeys()).stream(),
                        aggregation.aggregations().values().stream()
                                .map(SymbolsExtractor::extractUnique)
                                .flatMap(Set::stream))
                .collect(toImmutableSet());
    }

    private static LogicalAggregation rename(LogicalAggregation aggregation, Map<Symbol, Symbol> names, SymbolTable symbols)
    {
        SymbolMapper mapper = new SymbolMapper(symbol -> names.getOrDefault(symbol, symbol));
        return LogicalAggregation.groupBy(
                aggregation.step(),
                symbols.ids(mapper.mapAndDistinct(symbols.symbols(aggregation.groupingKeys()))),
                aggregation.aggregations().entrySet().stream()
                        .collect(toImmutableMap(entry -> mapper.map(entry.getKey()), entry -> mapper.map(entry.getValue()))));
    }
}
