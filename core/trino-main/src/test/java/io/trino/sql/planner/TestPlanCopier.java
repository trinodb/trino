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

import com.google.common.collect.ImmutableList;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPlanCopier
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    @Test
    public void testCopyDeepPlan()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        PlanBuilder p = new PlanBuilder(idAllocator, PLANNER_CONTEXT, TEST_SESSION);

        // a chain of projections, each one computing a new symbol from the one below and dropping it
        Symbol symbol = p.symbol("s0", BIGINT);
        PlanNode plan = p.values(symbol);
        for (int i = 1; i <= 500; i++) {
            Symbol next = p.symbol("s" + i, BIGINT);
            plan = p.project(Assignments.of(next, add(symbol, 1)), plan);
            symbol = next;
        }

        NodeAndMappings copy = PlanCopier.copyPlan(plan, ImmutableList.of(symbol), new SymbolAllocator(allSymbols(plan)), idAllocator);

        assertThat(copy.getFields()).hasSize(1);
        assertThat(copy.getNode().getOutputSymbols()).containsExactlyElementsOf(copy.getFields());
        Set<Symbol> originalSymbols = allSymbols(plan);
        Set<Symbol> copiedSymbols = allSymbols(copy.getNode());
        assertThat(copiedSymbols).hasSize(originalSymbols.size());
        assertThat(copiedSymbols).doesNotContainAnyElementsOf(originalSymbols);
        assertReferencesSourceOutputs(copy.getNode());
    }

    @Test
    public void testCopyCorrelatedSubquery()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        PlanBuilder p = new PlanBuilder(idAllocator, PLANNER_CONTEXT, TEST_SESSION);

        Symbol correlation = p.symbol("c", BIGINT);
        Symbol value = p.symbol("v", BIGINT);
        Symbol projected = p.symbol("x", BIGINT);
        Symbol result = p.symbol("r", BIGINT);
        // the correlation symbol is referenced above a node (the filter's source) that does not output it,
        // and the projection on top outputs neither of the symbols it reads
        PlanNode subquery = p.project(
                Assignments.of(result, add(projected, 2)),
                p.project(
                        Assignments.of(projected, add(value, 1)),
                        p.filter(
                                lessThan(correlation, value),
                                p.values(value))));
        PlanNode plan = p.correlatedJoin(ImmutableList.of(correlation), p.values(correlation), subquery);

        NodeAndMappings copy = PlanCopier.copyPlan(plan, ImmutableList.of(correlation, result), new SymbolAllocator(allSymbols(plan)), idAllocator);

        CorrelatedJoinNode copiedJoin = (CorrelatedJoinNode) copy.getNode();
        Symbol copiedCorrelation = copy.getFields().get(0);
        assertThat(copiedCorrelation).isNotEqualTo(correlation);
        assertThat(copiedJoin.getCorrelation()).containsExactly(copiedCorrelation);
        assertThat(copiedJoin.getInput().getOutputSymbols()).containsExactly(copiedCorrelation);
        assertThat(copiedJoin.getOutputSymbols()).containsExactlyElementsOf(copy.getFields());

        FilterNode copiedFilter = (FilterNode) searchFrom(copiedJoin.getSubquery()).where(FilterNode.class::isInstance).findOnlyElement();
        Symbol copiedValue = ((ValuesNode) copiedFilter.getSource()).getOutputSymbols().getFirst();
        assertThat(copiedFilter.getPredicate())
                .isEqualTo(lessThan(copiedCorrelation, copiedValue));
        assertReferencesSourceOutputs(copiedJoin.getSubquery());
        assertThat(allSymbols(copy.getNode())).doesNotContainAnyElementsOf(allSymbols(plan));
    }

    private static Call add(Symbol symbol, long value)
    {
        return new Call(FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT)), ImmutableList.of(symbol.toSymbolReference(), new Constant(BIGINT, value)));
    }

    private static Call lessThan(Symbol left, Symbol right)
    {
        return new Call(FUNCTIONS.resolveOperator(OperatorType.LESS_THAN, ImmutableList.of(BIGINT, BIGINT)), ImmutableList.of(left.toSymbolReference(), right.toSymbolReference()));
    }

    private static Set<Symbol> allSymbols(PlanNode plan)
    {
        Set<Symbol> symbols = new HashSet<>();
        for (PlanNode node : searchFrom(plan).findAll()) {
            symbols.addAll(node.getOutputSymbols());
            symbols.addAll(SymbolsExtractor.extractUniqueNonRecursive(node));
        }
        return symbols;
    }

    private static void assertReferencesSourceOutputs(PlanNode plan)
    {
        for (PlanNode node : searchFrom(plan).findAll()) {
            if (node instanceof ProjectNode project) {
                Set<Symbol> sourceOutputs = Set.copyOf(project.getSource().getOutputSymbols());
                project.getAssignments().expressions().forEach(expression ->
                        assertThat(SymbolsExtractor.extractUnique(expression)).isSubsetOf(sourceOutputs));
            }
        }
    }
}
