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
import io.trino.metadata.TableHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.LogicalPlanTranslator;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.verifier.PlanVerifier;
import io.trino.sql.planner.verifier.Verdict;
import io.trino.testing.TestingHandles;
import io.trino.testing.TestingMetadata.TestingColumnHandle;
import io.trino.testing.TestingMetadata.TestingTableHandle;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.v2.cascades.rule.CascadesRuleTester.sum;
import static io.trino.sql.planner.verifier.Verdict.Kind.EQUIVALENT;
import static io.trino.sql.planner.verifier.Verdict.Kind.WRONG_ROWS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Proves that the plans of a rule return the same rows as the plan it matches, for all inputs with a few rows
 */
class TestVerifiedRules
{
    private static final Symbol CUSTOMER = new Symbol(BIGINT, "customer");
    private static final Symbol SALES = new Symbol(BIGINT, "sales");
    private static final Symbol TOTAL = new Symbol(BIGINT, "total");
    private static final Symbol ID = new Symbol(BIGINT, "id");
    private static final Symbol NAME = new Symbol(BIGINT, "name");

    private final PlannerContext plannerContext = new TestingFunctionResolution().getPlannerContext();
    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
    private final InputGroup sales = tester.input(CUSTOMER, SALES);
    private final InputGroup customers = tester.input(ID, NAME);
    private final PlanNode salesScan = scan("sales", CUSTOMER, SALES);
    private final PlanNode customersScan = scan("customers", ID, NAME);

    @Test
    void testCommuteJoin()
    {
        for (JoinType type : JoinType.values()) {
            Symbol[] output = switch (type) {
                case INNER, LEFT, RIGHT, FULL -> new Symbol[] {CUSTOMER, SALES, ID, NAME};
                case LEFT_SEMI, LEFT_ANTI -> new Symbol[] {CUSTOMER, SALES};
                case RIGHT_SEMI, RIGHT_ANTI -> new Symbol[] {ID, NAME};
                // The other columns can come from any match
                case LEFT_MARK -> new Symbol[] {CUSTOMER, SALES, ID};
                case RIGHT_MARK -> new Symbol[] {CUSTOMER, ID, NAME};
            };
            LogicalJoin join = tester.join(type, CUSTOMER, ID)
                    .filter(comparison(LESS_THAN, SALES.toSymbolReference(), NAME.toSymbolReference()))
                    .output(output)
                    .build();
            LogicalPlan commuted = getOnlyElement(tester.apply(new CommuteJoin(), join, sales, customers));
            LogicalPlanTranslator translator = translator(ImmutableMap.of(sales, salesScan, customers, customersScan));
            assertThat(verify(translator.toPlanNode(join, salesScan, customersScan), translator.toPlanNode(commuted), output).kind())
                    .as("%s join", type)
                    .isEqualTo(EQUIVALENT);
        }
    }

    @Test
    void testPushPartialAggregationThroughJoin()
    {
        LogicalAggregation finalStep = aggregation(FINAL, sum(TOTAL, TOTAL), NAME);
        LogicalAggregation partial = aggregation(PARTIAL, sum(TOTAL, SALES), NAME);
        LogicalJoin join = tester.join(INNER, CUSTOMER, ID).output(NAME, SALES).build();
        LogicalPlan pushed = getOnlyElement(tester.apply(new PushPartialAggregationThroughJoin(plannerContext), partial, tester.input(join, sales, customers)));

        LogicalPlanTranslator translator = translator(ImmutableMap.of(sales, salesScan, customers, customersScan));
        PlanNode original = translator.toPlanNode(finalStep, translator.toPlanNode(partial, translator.toPlanNode(join, salesScan, customersScan)));
        // The sums are too hard for three rows
        assertThat(verify(2, original, translator.toPlanNode(finalStep, translator.toPlanNode(pushed)), NAME, TOTAL).kind()).isEqualTo(EQUIVALENT);

        // Partial results with the same total are not one of them twice
        PlanNode distinctResults = translator.toPlanNode(aggregation(SINGLE, ImmutableMap.of(), NAME, TOTAL), translator.toPlanNode(pushed));
        assertThat(verify(2, original, translator.toPlanNode(finalStep, distinctResults), NAME, TOTAL).kind()).isEqualTo(WRONG_ROWS);
    }

    @Test
    void testRemoveDistinctBelowJoin()
    {
        LogicalAggregation distinct = aggregation(SINGLE, ImmutableMap.of(), ID);
        InputGroup distinctCustomers = tester.input(distinct, customers);
        for (JoinType type : ImmutableList.of(INNER, LEFT_SEMI, LEFT_ANTI)) {
            LogicalJoin join = tester.join(type, CUSTOMER, ID).output(CUSTOMER, SALES).build();
            LogicalPlan withoutDistinct = getOnlyElement(tester.apply(new RemoveDistinctBelowJoin(), join, sales, distinctCustomers));
            LogicalPlanTranslator translator = translator(ImmutableMap.of(sales, salesScan, customers, customersScan));
            PlanNode original = translator.toPlanNode(join, salesScan, translator.toPlanNode(distinct, customersScan));
            assertThat(verify(original, translator.toPlanNode(withoutDistinct), CUSTOMER, SALES).kind())
                    .as("%s join", type)
                    .isEqualTo(EQUIVALENT);

            // An inner join returns a row for each match
            assertThat(verify(original, translator.toPlanNode(join, salesScan, customersScan), CUSTOMER, SALES).kind())
                    .as("%s join without the distinct step", type)
                    .isEqualTo(type == INNER ? WRONG_ROWS : EQUIVALENT);
        }
    }

    private LogicalPlanTranslator translator(Map<InputGroup, PlanNode> inputs)
    {
        return new LogicalPlanTranslator(tester.symbols(), idAllocator, inputs);
    }

    private Verdict verify(PlanNode original, PlanNode replacement, Symbol... columns)
    {
        return verify(3, original, replacement, columns);
    }

    private Verdict verify(int tableRows, PlanNode original, PlanNode replacement, Symbol... columns)
    {
        // The plans can have their columns in another order
        Assignments assignments = Assignments.identity(columns);
        return new PlanVerifier(tableRows).verify(
                new ProjectNode(idAllocator.getNextId(), original, assignments),
                new ProjectNode(idAllocator.getNextId(), replacement, assignments));
    }

    private LogicalAggregation aggregation(Step step, Map<Symbol, Aggregation> aggregations, Symbol... groupingKeys)
    {
        return LogicalAggregation.groupBy(step, tester.ids(groupingKeys), aggregations);
    }

    private PlanNode scan(String table, Symbol... columns)
    {
        return new TableScanNode(
                idAllocator.getNextId(),
                new TableHandle(TestingHandles.TEST_CATALOG_HANDLE, new TestingTableHandle(new SchemaTableName("schema", table)), TestingTransactionHandle.create()),
                ImmutableList.copyOf(columns),
                Arrays.stream(columns).collect(toImmutableMap(column -> column, column -> new TestingColumnHandle(column.name()))),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());
    }
}
