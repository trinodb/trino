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
package io.trino.sql.planner.plan;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsAndCostSummary;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestJoinNode
{
    @Test
    public void testValidateSymbolsPreservesAllInvariants()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        Symbol l1 = new Symbol(BIGINT, "l1");
        Symbol l2 = new Symbol(BIGINT, "l2");
        Symbol r1 = new Symbol(BIGINT, "r1");
        Symbol r2 = new Symbol(BIGINT, "r2");
        Symbol missing = new Symbol(BIGINT, "missing");

        PlanNode left = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(l1, l2), ImmutableList.of());
        PlanNode right = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(r1, r2), ImmutableList.of());

        // Valid: exact outputs, pruned subsequence, reordered outputs
        JoinNode exact = createJoin(idAllocator, left, right, ImmutableList.of(new EquiJoinClause(l1, r1)), left.getOutputSymbols(), right.getOutputSymbols(), Optional.empty());
        assertThat(exact.getOutputSymbols()).containsExactly(l1, l2, r1, r2);

        JoinNode reordered = createJoin(idAllocator, left, right, ImmutableList.of(new EquiJoinClause(l1, r1)), ImmutableList.of(l2, l1), ImmutableList.of(r2), Optional.empty());
        assertThat(reordered.getOutputSymbols()).containsExactly(l2, l1, r2);

        // Copy methods reuse outputSymbols without rebuilding
        assertThat(exact.withDistributionType(DistributionType.PARTITIONED).getOutputSymbols()).isSameAs(exact.getOutputSymbols());
        assertThat(exact.withReorderJoinStatsAndCost(new PlanNodeStatsAndCostSummary(1, 2, 3, 4, 5)).getOutputSymbols()).isSameAs(exact.getOutputSymbols());
        assertThat(exact.withSpillable(true).getOutputSymbols()).isSameAs(exact.getOutputSymbols());
        assertThat(exact.withMaySkipOutputDuplicates().getOutputSymbols()).isSameAs(exact.getOutputSymbols());
        assertThat(exact.withoutDynamicFilters().getOutputSymbols()).isSameAs(exact.getOutputSymbols());

        // Invalid left output symbol
        assertThatThrownBy(() -> createJoin(idAllocator, left, right, ImmutableList.of(), ImmutableList.of(l1, missing), right.getOutputSymbols(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Left source inputs do not contain all left output symbols");

        // Invalid right output symbol
        assertThatThrownBy(() -> createJoin(idAllocator, left, right, ImmutableList.of(), left.getOutputSymbols(), ImmutableList.of(missing), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Right source inputs do not contain all right output symbols");

        // Invalid filter symbol
        assertThatThrownBy(() -> createJoin(
                idAllocator,
                left,
                right,
                ImmutableList.of(new EquiJoinClause(l1, r1)),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                Optional.of(comparison(ComparisonOperator.LESS_THAN, l1.toSymbolReference(), missing.toSymbolReference()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Some filter inputs missing from left/right");

        // Unnormalized criteria (flipped left/right)
        assertThatThrownBy(() -> createJoin(
                idAllocator,
                left,
                right,
                ImmutableList.of(new EquiJoinClause(r1, l1)),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Equality join criteria should be normalized according to join sides");
    }

    private static JoinNode createJoin(
            PlanNodeIdAllocator idAllocator,
            PlanNode left,
            PlanNode right,
            List<EquiJoinClause> criteria,
            List<Symbol> leftOutputs,
            List<Symbol> rightOutputs,
            Optional<Expression> filter)
    {
        return new JoinNode(
                idAllocator.getNextId(),
                INNER,
                left,
                right,
                criteria,
                leftOutputs,
                rightOutputs,
                false,
                filter,
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }
}
