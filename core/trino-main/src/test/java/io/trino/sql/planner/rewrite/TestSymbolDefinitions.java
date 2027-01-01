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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.rewrite.SymbolUnaliasing.reallocateSymbols;
import static org.assertj.core.api.Assertions.assertThat;

class TestSymbolDefinitions
{
    private final PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
    private final SymbolAllocator symbolAllocator = new SymbolAllocator(ImmutableList.of());
    private final PlanBuilder p = new PlanBuilder(idAllocator, PLANNER_CONTEXT, TEST_SESSION);

    @Test
    void testDefinedOnce()
    {
        PlanNode plan = p.join(INNER, p.values(symbolAllocator.newSymbol("left", BIGINT)), p.values(symbolAllocator.newSymbol("right", BIGINT)));
        assertThat(defineOnce(plan)).isSameAs(plan);
    }

    @Test
    void testProjection()
    {
        Symbol replaced = symbolAllocator.newSymbol("replaced", BIGINT);
        Symbol kept = symbolAllocator.newSymbol("kept", BIGINT);
        ProjectNode project = (ProjectNode) defineOnce(p.project(
                Assignments.of(replaced, new Constant(BIGINT, null), kept, kept.toSymbolReference()),
                p.values(replaced, kept)));

        List<Symbol> input = project.getSource().getOutputSymbols();
        assertThat(input).hasSize(2).doesNotContain(replaced, kept);
        assertThat(project.getAssignments().assignments()).isEqualTo(ImmutableMap.of(replaced, new Constant(BIGINT, null), kept, input.getLast().toSymbolReference()));
    }

    @Test
    void testProjectionOfUnion()
    {
        Symbol replaced = symbolAllocator.newSymbol("replaced", BIGINT);
        Symbol first = symbolAllocator.newSymbol("first", BIGINT);
        Symbol second = symbolAllocator.newSymbol("second", BIGINT);
        PlanNode plan = defineOnce(p.project(
                Assignments.of(replaced, new Constant(BIGINT, null)),
                p.union(ImmutableListMultimap.of(replaced, first, replaced, second), ImmutableList.of(p.values(first), p.values(second)))));

        assertThat(searchFrom(plan).whereIsInstanceOfAny(UnionNode.class).findOnlyElement().getOutputSymbols()).hasSize(1).doesNotContain(replaced);
    }

    @Test
    void testGroupingColumns()
    {
        Symbol common = symbolAllocator.newSymbol("common", BIGINT);
        Symbol nullable = symbolAllocator.newSymbol("nullable", BIGINT);
        Symbol argument = symbolAllocator.newSymbol("argument", BIGINT);
        Symbol groupIdSymbol = symbolAllocator.newSymbol("group", BIGINT);
        GroupIdNode groupId = (GroupIdNode) defineOnce(p.groupId(
                ImmutableList.of(ImmutableList.of(common, nullable), ImmutableList.of(common)),
                ImmutableList.of(argument),
                groupIdSymbol,
                p.values(common, nullable, argument)));

        assertThat(groupId.getOutputSymbols()).containsExactly(common, nullable, argument, groupIdSymbol);
        assertThat(searchFrom(groupId.getSource()).whereIsInstanceOfAny(ValuesNode.class).findOnlyElement().getOutputSymbols()).hasSize(3)
                .doesNotContain(common, nullable, argument);
    }

    private PlanNode defineOnce(PlanNode plan)
    {
        return SymbolDefinitions.defineOnce(plan, idAllocator, (input, symbols) -> reallocateSymbols(input, symbols, symbolAllocator));
    }
}
