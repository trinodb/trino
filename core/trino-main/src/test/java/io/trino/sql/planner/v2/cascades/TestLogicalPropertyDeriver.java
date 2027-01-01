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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.operator.OpaqueNodes;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import io.trino.testing.TestingHandles;
import io.trino.testing.TestingMetadata.TestingColumnHandle;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.v2.cascades.operator.LogicalJoinBuilder.join;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;

final class TestLogicalPropertyDeriver
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    private static final Symbol A = new Symbol(BIGINT, "a");
    private static final Symbol B = new Symbol(BIGINT, "b");
    private static final Symbol C = new Symbol(BIGINT, "c");
    private static final Symbol D = new Symbol(BIGINT, "d");
    private static final List<Symbol> SYMBOLS = ImmutableList.of(A, B, C, D);
    private static final Constant ONE = new Constant(BIGINT, 1L);
    private static final Constant NULL = new Constant(BIGINT, null);

    private final SymbolTable symbols = new SymbolTable();
    private final LogicalPropertyDeriver deriver = new LogicalPropertyDeriver(symbols);

    @Test
    void testNonNullAfterFilter()
    {
        Expression aIsSmaller = comparison(LESS_THAN, A.toSymbolReference(), B.toSymbolReference());
        Expression cIsOne = comparison(EQUAL, C.toSymbolReference(), ONE);
        assertNonNullAfterFilter(aIsSmaller, A, B);
        assertNonNullAfterFilter(not(aIsSmaller), A, B);
        assertNonNullAfterFilter(not(new IsNull(A.toSymbolReference())), A);
        assertNonNullAfterFilter(new Logical(AND, ImmutableList.of(aIsSmaller, cIsOne)), A, B, C);

        // Only one of the terms has to be true, and a null can be what makes a predicate true
        assertNonNullAfterFilter(new Logical(OR, ImmutableList.of(aIsSmaller, cIsOne)));
        assertNonNullAfterFilter(not(new Logical(AND, ImmutableList.of(aIsSmaller, cIsOne))));
        assertNonNullAfterFilter(new Logical(OR, ImmutableList.of(aIsSmaller, comparison(EQUAL, A.toSymbolReference(), ONE))), A);
        assertNonNullAfterFilter(new IsNull(A.toSymbolReference()));
        assertNonNullAfterFilter(new In(A.toSymbolReference(), ImmutableList.of(ONE)), A);
        assertNonNullAfterFilter(not(new In(A.toSymbolReference(), ImmutableList.of())));
        assertNonNullAfterFilter(comparison(LESS_THAN, new Coalesce(A.toSymbolReference(), B.toSymbolReference()), ONE));

        // The scan does not have to apply a dynamic filter
        assertNonNullAfterFilter(createDynamicFilterExpression(FUNCTIONS.getMetadata(), SQL_STANDARD, new DynamicFilterId("filter"), BIGINT, A.toSymbolReference()));
    }

    @Test
    void testNonNullProjection()
    {
        LogicalProject project = new LogicalProject(Assignments.builder()
                .put(B, A.toSymbolReference())
                .put(C, new Coalesce(NULL, ONE))
                .put(D, NULL)
                .build());
        assertThat(nonNull(project, input(A))).containsExactlyInAnyOrder(A, B, C);
        assertThat(nonNull(project, input())).containsExactlyInAnyOrder(C);
    }

    @Test
    void testNonNullJoin()
    {
        // The left side has A and B, and the right side has C and D
        assertNonNullAfterJoin(JoinType.INNER, A, B, C, D);
        assertNonNullAfterJoin(JoinType.LEFT, B);
        assertNonNullAfterJoin(JoinType.RIGHT, D);
        assertNonNullAfterJoin(JoinType.FULL);
        assertNonNullAfterJoin(JoinType.LEFT_SEMI, A, B);
        assertNonNullAfterJoin(JoinType.LEFT_ANTI, B);
        assertNonNullAfterJoin(JoinType.RIGHT_SEMI, C, D);
        assertNonNullAfterJoin(JoinType.RIGHT_ANTI, D);
        assertNonNullAfterJoin(JoinType.LEFT_MARK, B);
        assertNonNullAfterJoin(JoinType.RIGHT_MARK, D);
    }

    @Test
    void testNonNullUnion()
    {
        LogicalUnion union = new LogicalUnion(symbols.ids(ImmutableList.of(C)), ImmutableList.of(symbols.ids(ImmutableList.of(A)), symbols.ids(ImmutableList.of(B))), false);
        assertThat(nonNull(union, input(A), input(B))).containsExactly(C);
        assertThat(nonNull(union, input(A), input())).isEmpty();
    }

    @Test
    void testNonNullAggregation()
    {
        Map<Symbol, Aggregation> count = ImmutableMap.of(C, new Aggregation(
                FUNCTIONS.resolveFunction("count", ImmutableList.of()),
                ImmutableList.of(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));
        assertThat(nonNull(aggregation(SINGLE, count), input(A))).containsExactlyInAnyOrder(A, C);
        assertThat(nonNull(aggregation(PARTIAL, count), input(A))).containsExactly(A);
        // The keys are null in the row that a global grouping set adds for an empty input
        assertThat(nonNull(new LogicalAggregation(SINGLE, symbols.ids(ImmutableList.of(A, B)), count, 2, Set.of(1), OptionalInt.empty()), input(A))).containsExactly(C);
    }

    @Test
    void testNullsForEmptyInput()
    {
        PlanNode source = new ValuesNode(new PlanNodeId("source"), ImmutableList.of(A), ImmutableList.of());
        assertThat(nonNull(opaque(new EnforceSingleRowNode(new PlanNodeId("scalar"), source)), input(A))).isEmpty();
        assertThat(nonNull(opaque(new AssignUniqueId(new PlanNodeId("unique"), source, B)), input(A))).containsExactly(A);
    }

    private LogicalOpaque opaque(PlanNode node)
    {
        return OpaqueNodes.describe(node, new Unordered(), symbols).orElseThrow();
    }

    @Test
    void testNonNullLeaves()
    {
        ColumnHandle a = new TestingColumnHandle("a");
        ColumnHandle b = new TestingColumnHandle("b");
        TableScanNode scan = new TableScanNode(
                new PlanNodeId("scan"),
                TestingHandles.TEST_TABLE_HANDLE,
                ImmutableList.of(A, B),
                ImmutableMap.of(A, a, B, b),
                TupleDomain.withColumnDomains(ImmutableMap.of(a, Domain.singleValue(BIGINT, 1L), b, Domain.singleValue(BIGINT, 1L, true))),
                Optional.empty(),
                false,
                Optional.empty());
        assertThat(nonNull(new LogicalTableScan(scan))).containsExactly(A);

        ValuesNode values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(A, B), ImmutableList.of(new Row(ImmutableList.of(ONE, ONE)), new Row(ImmutableList.of(ONE, NULL))));
        assertThat(nonNull(new LogicalValues(values))).containsExactly(A);
    }

    private static Expression not(Expression expression)
    {
        return IrExpressions.not(FUNCTIONS.getMetadata(), SQL_STANDARD, expression);
    }

    private LogicalAggregation aggregation(AggregationNode.Step step, Map<Symbol, Aggregation> aggregations)
    {
        return LogicalAggregation.groupBy(step, symbols.ids(ImmutableList.of(A, B)), aggregations);
    }

    private void assertNonNullAfterFilter(Expression predicate, Symbol... expected)
    {
        assertThat(nonNull(new LogicalFilter(predicate), input())).containsExactlyInAnyOrder(expected);
    }

    private void assertNonNullAfterJoin(JoinType type, Symbol... expected)
    {
        LogicalJoin join = join(symbols, type, A, C).output(A, B, C, D).build();
        assertThat(nonNull(join, input(B), input(D))).containsExactlyInAnyOrder(expected);
    }

    private Set<Symbol> nonNull(LogicalOperator operator, LogicalProperties... inputs)
    {
        RowConstraints constraints = deriver.constraints(operator, ImmutableList.copyOf(inputs));
        return SYMBOLS.stream()
                .filter(symbol -> constraints.isNonNull(symbols.id(symbol)))
                .collect(toImmutableSet());
    }

    private LogicalProperties input(Symbol... nonNull)
    {
        return new LogicalProperties(
                symbols.set(SYMBOLS),
                RowConstraints.none().withNonNull(symbols.set(ImmutableList.copyOf(nonNull))),
                false);
    }
}
