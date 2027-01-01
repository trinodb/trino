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
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.TaskCountEstimator;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.cascades.CascadesMemo;
import io.trino.sql.planner.v2.cascades.CascadesRule;
import io.trino.sql.planner.v2.cascades.CascadesRules.IndexedRule;
import io.trino.sql.planner.v2.cascades.GroupStatsEstimator;
import io.trino.sql.planner.v2.cascades.ImplementationRule;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.MemoBuilder;
import io.trino.sql.planner.v2.cascades.RuleApplier;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoinBuilder;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.RowEstimate;
import io.trino.sql.planner.v2.cascades.property.StatsConfidence;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;

/**
 * Applies rules to operators. Most rules only need {@link #apply}, which returns what the rule returns.
 * {@link #explore} and {@link #operators} show what the search makes of it.
 */
public final class CascadesRuleTester
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    private final CascadesMemo memo = new CascadesMemo();
    private final SymbolTable symbols = new SymbolTable();
    private final MemoBuilder memoBuilder;
    private final RuleContext context;
    // The position in this list is the index of a rule
    private final List<CascadesRule<?>> exploredRules = new ArrayList<>();

    public CascadesRuleTester()
    {
        this(TEST_SESSION);
    }

    public CascadesRuleTester(Session session)
    {
        CascadesSettings settings = CascadesSettings.from(session, new TaskCountEstimator(() -> 8), getQueryMaxMemoryPerNode(session), true);
        memoBuilder = new MemoBuilder(memo, symbols, new GroupStatsEstimator(
                memo,
                symbols,
                settings.taskCount() * settings.taskConcurrency(),
                (_, _) -> PlanNodeStatsEstimate.unknown(),
                session,
                _ -> TableStatistics.empty(),
                RuntimeInfoProvider.noImplementation()));
        context = new RuleContext(memoBuilder, settings, session, new SymbolAllocator(ImmutableList.of()));
    }

    public SymbolTable symbols()
    {
        return symbols;
    }

    public IntImmutableList ids(Symbol... symbols)
    {
        return this.symbols.ids(ImmutableList.copyOf(symbols));
    }

    public SymbolSet set(Symbol... symbols)
    {
        return this.symbols.set(ImmutableList.copyOf(symbols));
    }

    /**
     * Starts a join of two inputs on one pair of keys.
     */
    public LogicalJoinBuilder join(JoinType type, Symbol leftKey, Symbol rightKey)
    {
        return LogicalJoinBuilder.join(symbols, type, leftKey, rightKey);
    }

    public static Map<Symbol, Aggregation> sum(Symbol output, Symbol argument)
    {
        return ImmutableMap.of(output, new Aggregation(
                FUNCTIONS.resolveFunction("sum", fromTypes(argument.type())),
                ImmutableList.of(argument.toSymbolReference()),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));
    }

    /**
     * Returns an input with 1000 rows that nothing else is known about.
     */
    public InputGroup input(Symbol... outputSymbols)
    {
        return input(1000, RowConstraints.none(), outputSymbols);
    }

    public InputGroup input(double rowCount, RowConstraints constraints, Symbol... outputSymbols)
    {
        LogicalValues operator = new LogicalValues(new ValuesNode(new PlanNodeId("values"), ImmutableList.copyOf(outputSymbols), ImmutableList.of()));
        PlanNodeStatsEstimate stats = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(rowCount)
                .build();
        int group = memo.findOrCreateGroup(operator, () -> new GroupProperties(
                new LogicalProperties(symbols.set(ImmutableList.copyOf(outputSymbols)), constraints, rowCount <= 1),
                RowEstimate.of(stats, StatsConfidence.EXACT, 1, ImmutableList.copyOf(outputSymbols))));
        return new InputGroup(group, memoBuilder.properties(group));
    }

    /**
     * Returns an input that is computed by the given operator.
     */
    public InputGroup input(LogicalOperator operator, InputGroup... inputs)
    {
        int group = memoBuilder.group(operator, Arrays.stream(inputs).mapToInt(InputGroup::id).toArray());
        return new InputGroup(group, memoBuilder.properties(group));
    }

    public <T extends LogicalOperator> List<LogicalPlan> apply(TransformationRule<T> rule, T operator, InputGroup... inputs)
    {
        if (!rule.isEnabled(context.settings())) {
            return ImmutableList.of();
        }
        return rule.apply(match(operator, inputs), context);
    }

    public <T extends LogicalOperator> List<PhysicalOperator> apply(ImplementationRule<? super T> rule, T operator, InputGroup... inputs)
    {
        return apply(rule, operator, ImmutableList.copyOf(inputs));
    }

    private <T extends LogicalOperator> List<PhysicalOperator> apply(ImplementationRule<T> rule, LogicalOperator operator, List<InputGroup> inputs)
    {
        if (!rule.isEnabled(context.settings())) {
            return ImmutableList.of();
        }
        return rule.apply(match(rule.operatorType().cast(operator), inputs.toArray(InputGroup[]::new)), context);
    }

    private <T extends LogicalOperator> Match<T> match(T operator, InputGroup... inputs)
    {
        return new Match<>(operator, ImmutableList.copyOf(inputs), input(operator, inputs).properties());
    }

    /**
     * Applies a rule to every operator of a group in the same way as the search does.
     */
    public void explore(CascadesRule<?> rule, InputGroup group)
    {
        if (!exploredRules.contains(rule)) {
            exploredRules.add(rule);
        }
        IndexedRule indexedRule = new IndexedRule(exploredRules.indexOf(rule), rule);
        RuleApplier applier = new RuleApplier(memoBuilder, context);
        for (int expression : memo.group(group.id()).logicalExpressions().toIntArray()) {
            if (rule.operatorType().isInstance(memo.expression(expression).operator())) {
                applier.apply(indexedRule, expression);
            }
        }
    }

    /**
     * Returns the logical operators at the top of all known plans for a group.
     */
    public List<LogicalOperator> operators(InputGroup group)
    {
        return memo.group(group.id()).logicalExpressions().intStream()
                .mapToObj(expression -> (LogicalOperator) memo.expression(expression).operator())
                .collect(toImmutableList());
    }
}
