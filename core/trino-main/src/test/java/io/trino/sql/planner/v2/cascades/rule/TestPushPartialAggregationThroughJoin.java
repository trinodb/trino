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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.sql.planner.v2.cascades.rule.CascadesRuleTester.sum;
import static org.assertj.core.api.Assertions.assertThat;

class TestPushPartialAggregationThroughJoin
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final PushPartialAggregationThroughJoin RULE = new PushPartialAggregationThroughJoin(FUNCTIONS.getPlannerContext());
    private static final Symbol DATE = new Symbol(BIGINT, "date");
    private static final Symbol STORE = new Symbol(BIGINT, "store");
    private static final Symbol SALES = new Symbol(BIGINT, "sales");
    private static final Symbol ID = new Symbol(BIGINT, "id");
    private static final Symbol YEAR = new Symbol(BIGINT, "year");
    private static final Symbol TOTAL = new Symbol(BIGINT, "total");

    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final InputGroup sales = tester.input(DATE, STORE, SALES);
    private final InputGroup dates = tester.input(ID, YEAR);

    @Test
    void testGroupsByJoinKeyBelowJoin()
    {
        InputGroup input = tester.input(join(INNER, STORE, SALES, YEAR), sales, dates);

        // The partial results of the dates of a year still have to be combined, because the join returns more rows than it gets
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), STORE, YEAR), input)).containsExactly(
                plan(aggregation(INTERMEDIATE, sum(TOTAL, TOTAL), STORE, YEAR),
                        plan(join(INNER, STORE, YEAR, TOTAL),
                                plan(aggregation(PARTIAL, sum(TOTAL, SALES), DATE, STORE), sales),
                                dates)));

        // There is nothing left to combine, unless a date is there more than once
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), DATE, STORE), input)).containsExactly(
                plan(join(INNER, DATE, STORE, TOTAL),
                        plan(aggregation(PARTIAL, sum(TOTAL, SALES), DATE, STORE), sales),
                        dates));
    }

    @Test
    void testComputesColumnsBelowJoin()
    {
        Symbol salesOrZero = new Symbol(BIGINT, "sales_or_zero");
        Symbol yearOrZero = new Symbol(BIGINT, "year_or_zero");
        Assignments assignments = Assignments.of(salesOrZero, orZero(SALES), yearOrZero, orZero(YEAR));
        InputGroup input = tester.input(new LogicalProject(assignments), tester.input(join(INNER, SALES, YEAR), sales, dates));

        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, salesOrZero), yearOrZero), input)).containsExactly(
                plan(aggregation(INTERMEDIATE, sum(TOTAL, TOTAL), yearOrZero),
                        plan(join(INNER, yearOrZero, TOTAL),
                                plan(aggregation(PARTIAL, sum(TOTAL, salesOrZero), DATE),
                                        plan(project(ImmutableMap.of(DATE, DATE.toSymbolReference(), salesOrZero, orZero(SALES))), sales)),
                                plan(project(ImmutableMap.of(ID, ID.toSymbolReference(), yearOrZero, orZero(YEAR))), dates))));
    }

    @Test
    void testExpressionThatMayFail()
    {
        // The join can drop the sales that were made by store zero
        assertThat(applyToSumOf(DIVIDE, LEFT_SEMI, dates)).isEmpty();
        assertThat(applyToSumOf(MULTIPLY, LEFT_SEMI, dates)).hasSize(1);
        // The default optimizer accepts this for an inner join
        assertThat(applyToSumOf(DIVIDE, INNER, dates)).hasSize(1);
        // An inner join with distinct dates is a semi join, too
        InputGroup distinctDates = tester.input(LogicalAggregation.groupBy(SINGLE, tester.ids(ID), ImmutableMap.of()), dates);
        assertThat(applyToSumOf(DIVIDE, INNER, distinctDates)).isEmpty();
        assertThat(applyToSumOf(MULTIPLY, INNER, distinctDates)).hasSize(1);
        // The partial step on the dates would leave the grouping key to be computed for all sales
        assertThat(applyToMirroredJoinGroupedBy(DIVIDE, distinctDates)).isEmpty();
        assertThat(applyToMirroredJoinGroupedBy(MULTIPLY, distinctDates)).hasSize(1);
    }

    private List<LogicalPlan> applyToSumOf(OperatorType operator, JoinType joinType, InputGroup joinedDates)
    {
        Symbol computed = new Symbol(BIGINT, "computed");
        LogicalProject project = new LogicalProject(Assignments.of(computed, salesAndStore(operator), DATE, DATE.toSymbolReference()));
        InputGroup input = tester.input(project, tester.input(join(joinType, DATE, STORE, SALES), sales, joinedDates));
        return tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, computed), DATE), input);
    }

    private List<LogicalPlan> applyToMirroredJoinGroupedBy(OperatorType operator, InputGroup joinedDates)
    {
        Symbol computed = new Symbol(BIGINT, "computed");
        LogicalProject project = new LogicalProject(Assignments.of(computed, salesAndStore(operator), ID, ID.toSymbolReference()));
        LogicalJoin join = tester.join(INNER, ID, DATE).output(ID, STORE, SALES).build();
        return tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, ID), computed), tester.input(project, tester.input(join, joinedDates, sales)));
    }

    private static Expression salesAndStore(OperatorType operator)
    {
        return new Call(FUNCTIONS.resolveOperator(operator, ImmutableList.of(BIGINT, BIGINT)), ImmutableList.of(SALES.toSymbolReference(), STORE.toSymbolReference()));
    }

    @Test
    void testColumnsOfJoinCondition()
    {
        LogicalJoin join = tester.join(INNER, DATE, ID)
                .filter(comparison(LESS_THAN, STORE.toSymbolReference(), YEAR.toSymbolReference()))
                .output(SALES, YEAR)
                .build();
        InputGroup input = tester.input(join, sales, dates);

        // This takes more keys than the query has
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), YEAR), input)).isEmpty();
        // The join returns more rows than there are groups, but there would be little to combine as nearly every row is another group
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), YEAR, ID), input)).isEmpty();
    }

    @Test
    void testJoinConditionThatDistinguishesEqualValues()
    {
        // The partial step would keep only one of 0.0 and -0.0
        Symbol discount = new Symbol(DOUBLE, "discount");
        Symbol minimum = new Symbol(DOUBLE, "minimum");
        LogicalJoin join = tester.join(INNER, DATE, ID)
                .filter(comparison(LESS_THAN, minimum.toSymbolReference(), discount.toSymbolReference()))
                .output(DATE, discount, SALES)
                .build();
        LogicalAggregation aggregation = aggregation(PARTIAL, sum(TOTAL, SALES), DATE, discount);

        assertThat(tester.apply(RULE, aggregation, tester.input(join, tester.input(DATE, discount, SALES), tester.input(ID, minimum)))).isEmpty();
    }

    @Test
    void testRandomJoinCondition()
    {
        // Each row has its own chance, not each group
        Expression random = comparison(LESS_THAN, FUNCTIONS.functionCallBuilder("random").build(), new Constant(DOUBLE, 0.5));
        LogicalJoin join = tester.join(INNER, DATE, ID).filter(random).output(DATE, STORE, SALES).build();

        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), DATE, STORE), tester.input(join, sales, dates))).isEmpty();
    }

    @Test
    void testJoinTypes()
    {
        assertThat(applyTo(INNER)).hasSize(1);
        assertThat(applyTo(LEFT)).hasSize(1);
        // A date without sales gets nulls, which the sum ignores
        assertThat(applyTo(RIGHT)).hasSize(1);
        // The sales without a date are not in any of the groups
        assertThat(applyTo(FULL)).isEmpty();
    }

    @Test
    void testNullsOfOuterJoin()
    {
        InputGroup input = tester.input(join(RIGHT, STORE, SALES, YEAR), sales, dates);
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), STORE, YEAR), input)).hasSize(1);
        // These aggregations also use the rows that the join returns for a date without sales
        assertThat(tester.apply(RULE, aggregation(PARTIAL, aggregate("array_agg", SALES.toSymbolReference()), YEAR), input)).isEmpty();
        assertThat(tester.apply(RULE, aggregation(PARTIAL, aggregate("count"), YEAR), input)).isEmpty();
        // The null of such a date becomes a value above the join
        Symbol computed = new Symbol(BIGINT, "computed");
        InputGroup projected = tester.input(project(ImmutableMap.of(computed, orZero(SALES), STORE, STORE.toSymbolReference(), YEAR, YEAR.toSymbolReference())), input);
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, computed), YEAR), projected)).isEmpty();
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, STORE), YEAR, computed), projected)).isEmpty();
    }

    private static Map<Symbol, Aggregation> aggregate(String function, Expression... arguments)
    {
        return ImmutableMap.of(TOTAL, new Aggregation(
                FUNCTIONS.resolveFunction(function, fromTypes(Arrays.stream(arguments).map(Expression::type).toList())),
                ImmutableList.copyOf(arguments),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));
    }

    @Test
    void testExpressionOnOuterSide()
    {
        // This must also see the nulls that the join returns
        Symbol yearOrZero = new Symbol(BIGINT, "year_or_zero");
        LogicalProject project = new LogicalProject(Assignments.of(SALES, SALES.toSymbolReference(), yearOrZero, orZero(YEAR)));
        InputGroup input = tester.input(project, tester.input(join(LEFT, SALES, YEAR), sales, dates));
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), yearOrZero), input)).isEmpty();
    }

    private List<LogicalPlan> applyTo(JoinType type)
    {
        return tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, SALES), YEAR), tester.input(join(type, SALES, YEAR), sales, dates));
    }

    @Test
    void testAggregationThatCannotBePushedDown()
    {
        InputGroup input = tester.input(join(INNER, SALES, YEAR), sales, dates);
        assertThat(tester.apply(RULE, aggregation(FINAL, sum(TOTAL, SALES), YEAR), input)).isEmpty();
        // The rule sees the other side when it matches the join with swapped inputs
        assertThat(tester.apply(RULE, aggregation(PARTIAL, sum(TOTAL, YEAR), YEAR), input)).isEmpty();
    }

    private LogicalJoin join(JoinType type, Symbol... outputSymbols)
    {
        return tester.join(type, DATE, ID).output(outputSymbols).build();
    }

    private LogicalAggregation aggregation(Step step, Map<Symbol, Aggregation> aggregations, Symbol... groupingKeys)
    {
        return LogicalAggregation.groupBy(step, tester.ids(groupingKeys), aggregations);
    }

    private static Expression orZero(Symbol symbol)
    {
        return new Coalesce(symbol.toSymbolReference(), new Constant(BIGINT, 0L));
    }

    private static LogicalProject project(Map<Symbol, Expression> assignments)
    {
        return new LogicalProject(new Assignments(assignments));
    }
}
