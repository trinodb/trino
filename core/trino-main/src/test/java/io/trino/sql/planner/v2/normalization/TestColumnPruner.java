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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.type.ArrayType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.tree.NullLiteral;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static org.assertj.core.api.Assertions.assertThat;

class TestColumnPruner
{
    private final PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
    private final SymbolAllocator symbolAllocator = new SymbolAllocator(ImmutableList.of());

    @Test
    void testNothingToPrune()
    {
        Symbol key = symbolAllocator.newSymbol("key", BIGINT);
        PlanNode plan = output(new LimitNode(idAllocator.getNextId(), values(key), 10, false), key);
        assertThat(prune(plan)).isSameAs(plan);
    }

    @Test
    void testColumnReadOnlyByJoin()
    {
        Symbol leftKey = symbolAllocator.newSymbol("left_key", BIGINT);
        Symbol leftValue = symbolAllocator.newSymbol("left_value", BIGINT);
        Symbol rightKey = symbolAllocator.newSymbol("right_key", BIGINT);
        Symbol rightValue = symbolAllocator.newSymbol("right_value", BIGINT);
        JoinNode join = (JoinNode) pruneTo(
                join(values(leftKey, leftValue), values(rightKey, rightValue), new EquiJoinClause(leftKey, rightKey)),
                leftValue);

        assertThat(join.getOutputSymbols()).containsExactly(leftValue);
        assertThat(join.getLeft().getOutputSymbols()).containsExactly(leftKey, leftValue);
        assertThat(join.getRight().getOutputSymbols()).containsExactly(rightKey);
    }

    @Test
    void testColumnReadOnlyByFilter()
    {
        // A filter cannot drop a column, so there is a projection between the filter and the join
        Symbol key = symbolAllocator.newSymbol("key", BIGINT);
        Symbol flag = symbolAllocator.newSymbol("flag", BOOLEAN);
        Symbol rightKey = symbolAllocator.newSymbol("right_key", BIGINT);
        JoinNode join = (JoinNode) pruneTo(
                join(new FilterNode(idAllocator.getNextId(), values(key, flag), flag.toSymbolReference()), values(rightKey), new EquiJoinClause(key, rightKey)),
                key);

        assertThat(join.getLeft()).isInstanceOfSatisfying(ProjectNode.class, project -> {
            assertThat(project.getOutputSymbols()).containsExactly(key);
            assertThat(project.getSource()).isInstanceOf(FilterNode.class);
            assertThat(project.getSource().getOutputSymbols()).containsExactly(key, flag);
        });
    }

    @Test
    void testNodeThatOnlyAddsUnusedColumn()
    {
        Symbol key = symbolAllocator.newSymbol("key", BIGINT);
        Symbol filteringKey = symbolAllocator.newSymbol("filtering_key", BIGINT);
        Symbol match = symbolAllocator.newSymbol("match", BOOLEAN);
        Symbol unique = symbolAllocator.newSymbol("unique", BIGINT);
        Symbol rowNumber = symbolAllocator.newSymbol("row_number", BIGINT);
        ValuesNode source = values(key);

        assertThat(pruneTo(new SemiJoinNode(idAllocator.getNextId(), source, values(filteringKey), key, filteringKey, match, Optional.empty(), Optional.empty()), key)).isSameAs(source);
        assertThat(pruneTo(new AssignUniqueId(idAllocator.getNextId(), source, unique), key)).isSameAs(source);
        assertThat(pruneTo(new RowNumberNode(idAllocator.getNextId(), source, ImmutableList.of(key), false, rowNumber, Optional.empty()), key)).isSameAs(source);
        // This one also limits the rows
        assertThat(pruneTo(new RowNumberNode(idAllocator.getNextId(), source, ImmutableList.of(key), false, rowNumber, Optional.of(1)), key)).isNotSameAs(source);
        assertThat(pruneTo(new RowNumberNode(idAllocator.getNextId(), source, ImmutableList.of(), false, rowNumber, Optional.of(1)), key)).isInstanceOf(LimitNode.class);
        // The first rows are not just any rows
        assertThat(((ProjectNode) pruneTo(new RowNumberNode(idAllocator.getNextId(), source, ImmutableList.of(), true, rowNumber, Optional.of(1)), key)).getSource()).isInstanceOf(RowNumberNode.class);
    }

    @Test
    void testUnion()
    {
        Symbol first = symbolAllocator.newSymbol("first", BIGINT);
        Symbol second = symbolAllocator.newSymbol("second", BIGINT);
        Symbol left = symbolAllocator.newSymbol("left", BIGINT);
        Symbol right = symbolAllocator.newSymbol("right", BIGINT);
        // Both outputs read the same column of the second source
        UnionNode union = (UnionNode) pruneTo(
                new UnionNode(
                        idAllocator.getNextId(),
                        ImmutableList.of(values(left, right), values(left, right)),
                        ImmutableListMultimap.<Symbol, Symbol>builder()
                                .putAll(first, left, right)
                                .putAll(second, right, right)
                                .build(),
                        ImmutableList.of(first, second)),
                second);

        assertThat(union.getOutputSymbols()).containsExactly(second);
        assertThat(union.getSources()).allSatisfy(source -> assertThat(source.getOutputSymbols()).containsExactly(right));
    }

    @Test
    void testExchange()
    {
        Symbol key = symbolAllocator.newSymbol("key", BIGINT);
        Symbol first = symbolAllocator.newSymbol("first", BIGINT);
        Symbol second = symbolAllocator.newSymbol("second", BIGINT);
        Symbol unused = symbolAllocator.newSymbol("unused", BIGINT);
        // An exchange keeps its columns, even if nothing reads them, because the copies of a shared read must stay equal
        ExchangeNode exchange = (ExchangeNode) pruneTo(new ExchangeNode(
                idAllocator.getNextId(),
                GATHER,
                REMOTE,
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(key)),
                ImmutableList.of(join(values(first), values(second, unused), new EquiJoinClause(first, second)), values(second, unused)),
                ImmutableList.of(ImmutableList.of(first), ImmutableList.of(second)),
                Optional.empty())).getSources().getFirst();

        assertThat(exchange.getOutputSymbols()).containsExactly(key);
        assertThat(exchange.getSources().getFirst().getOutputSymbols()).containsExactly(first);
        assertThat(exchange.getSources().getLast().getOutputSymbols()).containsExactly(second);
    }

    @Test
    void testUnnest()
    {
        Symbol array = symbolAllocator.newSymbol("array", new ArrayType(BIGINT));
        Symbol replicated = symbolAllocator.newSymbol("replicated", BIGINT);
        Symbol element = symbolAllocator.newSymbol("element", BIGINT);
        Symbol ordinality = symbolAllocator.newSymbol("ordinality", BIGINT);
        // The array defines the number of rows, so it is needed even if nothing reads the elements
        UnnestNode unnest = (UnnestNode) pruneTo(new UnnestNode(
                idAllocator.getNextId(),
                values(replicated, array),
                ImmutableList.of(replicated),
                ImmutableList.of(new UnnestNode.Mapping(array, ImmutableList.of(element))),
                Optional.of(ordinality),
                LEFT)).getSources().getFirst();

        assertThat(unnest.getReplicateSymbols()).isEmpty();
        assertThat(unnest.getOrdinalitySymbol()).isEmpty();
        assertThat(unnest.getSource().getOutputSymbols()).containsExactly(array);
    }

    @Test
    void testCorrelatedColumn()
    {
        Symbol key = symbolAllocator.newSymbol("key", BIGINT);
        Symbol correlated = symbolAllocator.newSymbol("correlated", BIGINT);
        Symbol unused = symbolAllocator.newSymbol("unused", BIGINT);
        Symbol inner = symbolAllocator.newSymbol("inner", BIGINT);
        Symbol unusedInner = symbolAllocator.newSymbol("unused_inner", BIGINT);
        // Only the values of the subquery read the correlated column
        CorrelatedJoinNode join = (CorrelatedJoinNode) pruneTo(
                new CorrelatedJoinNode(
                        idAllocator.getNextId(),
                        values(key, correlated, unused),
                        values(
                                ImmutableList.of(inner, unusedInner),
                                ImmutableList.of(
                                        ImmutableList.of(correlated.toSymbolReference(), unused.toSymbolReference()),
                                        ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)))),
                        ImmutableList.of(correlated, unused),
                        INNER,
                        TRUE,
                        new NullLiteral()),
                inner).getSources().getFirst();

        assertThat(join.getCorrelation()).containsExactly(correlated);
        assertThat(join.getInput().getOutputSymbols()).containsExactly(correlated);
        assertThat(join.getSubquery().getOutputSymbols()).containsExactly(inner);
    }

    @Test
    void testValuesKeepTheirRows()
    {
        Symbol kept = symbolAllocator.newSymbol("kept", BIGINT);
        Symbol dropped = symbolAllocator.newSymbol("dropped", BIGINT);
        ValuesNode values = values(ImmutableList.of(kept, dropped), ImmutableList.of(
                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)),
                ImmutableList.of(new Constant(BIGINT, 3L), new Constant(BIGINT, 4L))));

        ValuesNode pruned = (ValuesNode) pruneTo(values, kept);
        assertThat(pruned.getOutputSymbols()).containsExactly(kept);
        assertThat(pruned.getRows()).hasValue(ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 3L)))));

        assertThat(pruneTo(values)).isInstanceOfSatisfying(ValuesNode.class, empty -> {
            assertThat(empty.getOutputSymbols()).isEmpty();
            assertThat(empty.getRowCount()).isEqualTo(2);
        });
    }

    @Test
    void testManyColumns()
    {
        // More columns than fit into one word of a bit set
        List<Symbol> columns = IntStream.range(0, 1000)
                .mapToObj(index -> symbolAllocator.newSymbol("column_" + index, BIGINT))
                .collect(toImmutableList());
        Symbol last = columns.getLast();
        PlanNode pruned = pruneTo(new FilterNode(idAllocator.getNextId(), values(columns.toArray(Symbol[]::new)), TRUE), columns.get(63), columns.get(64), last);
        assertThat(pruned.getOutputSymbols()).containsExactly(columns.get(63), columns.get(64), last);
    }

    /**
     * Prunes a plan of which only some columns are read
     */
    private PlanNode pruneTo(PlanNode plan, Symbol... columns)
    {
        return prune(output(plan, columns)).getSources().getFirst();
    }

    private PlanNode prune(PlanNode plan)
    {
        return ColumnPruner.pruneColumns(plan, PLANNER_CONTEXT.getMetadata(), TEST_SESSION, idAllocator);
    }

    private OutputNode output(PlanNode source, Symbol... columns)
    {
        List<String> names = Arrays.stream(columns)
                .map(Symbol::name)
                .collect(toImmutableList());
        return new OutputNode(idAllocator.getNextId(), source, names, ImmutableList.copyOf(columns));
    }

    private JoinNode join(PlanNode left, PlanNode right, EquiJoinClause clause)
    {
        return new JoinNode(
                idAllocator.getNextId(),
                INNER,
                left,
                right,
                ImmutableList.of(clause),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    private ValuesNode values(Symbol... columns)
    {
        return new ValuesNode(idAllocator.getNextId(), ImmutableList.copyOf(columns));
    }

    private ValuesNode values(List<Symbol> columns, List<List<Expression>> rows)
    {
        return new ValuesNode(idAllocator.getNextId(), columns, rows.stream()
                .map(Row::new)
                .collect(toImmutableList()));
    }
}
