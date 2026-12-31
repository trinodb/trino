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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Range;
import io.trino.connector.TestingColumnHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractCardinality;
import static org.assertj.core.api.Assertions.assertThat;

public class TestCardinalityExtractorPlanVisitor
{
    @Test
    public void testLimitOnTopOfValues()
    {
        PlanBuilder planBuilder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);

        assertThat(extractCardinality(planBuilder.limit(3, planBuilder.values(ImmutableList.of(), ImmutableList.of(ImmutableList.of()))))).isEqualTo(new Cardinality(Range.singleton(1L)));

        assertThat(extractCardinality(planBuilder.limit(3, planBuilder.values(ImmutableList.of(), ImmutableList.of(ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of()))))).isEqualTo(new Cardinality(Range.singleton(3L)));
    }

    @Test
    public void testAggregation()
    {
        PlanBuilder planBuilder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol symbol = planBuilder.symbol("symbol");
        ColumnHandle columnHandle = new TestingColumnHandle("column");

        // single default aggregation
        assertThat(extractCardinality(
                planBuilder.aggregation(builder -> builder
                        .singleGroupingSet()
                        .source(planBuilder.values(10))))).isEqualTo(new Cardinality(Range.singleton(1L)));

        // multiple grouping sets with default aggregation with source that produces arbitrary number of rows
        assertThat(extractCardinality(
                planBuilder.aggregation(builder -> builder
                        .groupingSets(AggregationNode.groupingSets(
                                ImmutableList.of(symbol),
                                2,
                                ImmutableSet.of(0)))
                        .source(planBuilder.tableScan(ImmutableList.of(symbol), ImmutableMap.of(symbol, columnHandle)))))).isEqualTo(new Cardinality(Range.atLeast(1L)));

        // multiple grouping sets with default aggregation with source that produces exact number of rows
        assertThat(extractCardinality(
                planBuilder.aggregation(builder -> builder
                        .groupingSets(AggregationNode.groupingSets(
                                ImmutableList.of(symbol),
                                2,
                                ImmutableSet.of(0)))
                        .source(planBuilder.values(10, symbol))))).isEqualTo(new Cardinality(Range.closed(1L, 10L)));

        // multiple grouping sets with default aggregation with source that produces no rows
        assertThat(extractCardinality(
                planBuilder.aggregation(builder -> builder
                        .groupingSets(AggregationNode.groupingSets(
                                ImmutableList.of(symbol),
                                2,
                                ImmutableSet.of(0)))
                        .source(planBuilder.values(0, symbol))))).isEqualTo(new Cardinality(Range.singleton(1L)));

        // single non-default aggregation with source that produces arbitrary number of rows
        assertThat(extractCardinality(
                planBuilder.aggregation(builder -> builder
                        .singleGroupingSet(symbol)
                        .source(planBuilder.tableScan(ImmutableList.of(symbol), ImmutableMap.of(symbol, columnHandle)))))).isEqualTo(new Cardinality(Range.atLeast(0L)));

        // single non-default aggregation with source that produces at least single row
        assertThat(extractCardinality(
                planBuilder.aggregation(builder -> builder
                        .singleGroupingSet(symbol)
                        .source(planBuilder.values(10, symbol))))).isEqualTo(new Cardinality(Range.closed(1L, 10L)));

        // single non-default aggregation with source that produces no rows
        assertThat(extractCardinality(
                planBuilder.aggregation(builder -> builder
                        .singleGroupingSet(symbol)
                        .source(planBuilder.values(0, symbol))))).isEqualTo(new Cardinality(Range.singleton(0L)));
    }

    @Test
    public void testDistinctLimit()
    {
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        PlanBuilder planBuilder = new PlanBuilder(idAllocator, PLANNER_CONTEXT, TEST_SESSION);
        Symbol symbol = planBuilder.symbol("symbol");
        ColumnHandle columnHandle = new TestingColumnHandle("column");

        assertThat(extractCardinality(
                planBuilder.distinctLimit(10, ImmutableList.of(symbol), planBuilder.tableScan(ImmutableList.of(symbol), ImmutableMap.of(symbol, columnHandle)))))
                .isEqualTo(new Cardinality(Range.closed(0L, 10L)));
        assertThat(extractCardinality(
                planBuilder.distinctLimit(10, ImmutableList.of(symbol), planBuilder.values(3, symbol))))
                .isEqualTo(new Cardinality(Range.closed(1L, 3L)));
        assertThat(extractCardinality(
                planBuilder.distinctLimit(0, ImmutableList.of(symbol), planBuilder.values(3, symbol))))
                .isEqualTo(new Cardinality(Range.singleton(0L)));
        assertThat(extractCardinality(
                planBuilder.distinctLimit(10, ImmutableList.of(symbol), planBuilder.values(0, symbol))))
                .isEqualTo(new Cardinality(Range.singleton(0L)));
        assertThat(extractCardinality(
                new DistinctLimitNode(idAllocator.getNextId(), planBuilder.values(3, symbol), 2, true, ImmutableList.of(symbol))))
                .isEqualTo(new Cardinality(Range.closed(1L, 3L)));
        assertThat(extractCardinality(
                new DistinctLimitNode(idAllocator.getNextId(), planBuilder.tableScan(ImmutableList.of(symbol), ImmutableMap.of(symbol, columnHandle)), 2, true, ImmutableList.of(symbol))))
                .isEqualTo(new Cardinality(Range.atLeast(0L)));
    }

    @Test
    public void testExplainAnalyze()
    {
        PlanBuilder planBuilder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol symbol = planBuilder.symbol("symbol");
        Symbol output = planBuilder.symbol("output", VARCHAR);
        ColumnHandle columnHandle = new TestingColumnHandle("column");

        assertThat(extractCardinality(
                planBuilder.explainAnalyzeNode(
                        output,
                        ImmutableList.of(symbol),
                        planBuilder.tableScan(ImmutableList.of(symbol), ImmutableMap.of(symbol, columnHandle)))))
                .isEqualTo(new Cardinality(Range.singleton(1L)));
    }

    @Test
    public void testRowNumber()
    {
        PlanBuilder planBuilder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol symbol = planBuilder.symbol("symbol");
        Symbol rowNumber = planBuilder.symbol("row_number");
        ColumnHandle columnHandle = new TestingColumnHandle("column");

        assertThat(extractCardinality(
                planBuilder.rowNumber(
                        ImmutableList.of(),
                        Optional.of(5),
                        rowNumber,
                        planBuilder.tableScan(ImmutableList.of(symbol), ImmutableMap.of(symbol, columnHandle)))))
                .isEqualTo(new Cardinality(Range.closed(0L, 5L)));

        assertThat(extractCardinality(
                planBuilder.rowNumber(
                        ImmutableList.of(),
                        Optional.of(2),
                        rowNumber,
                        planBuilder.values(3, symbol))))
                .isEqualTo(new Cardinality(Range.singleton(2L)));

        assertThat(extractCardinality(
                planBuilder.rowNumber(
                        ImmutableList.of(symbol),
                        Optional.of(5),
                        rowNumber,
                        planBuilder.tableScan(ImmutableList.of(symbol), ImmutableMap.of(symbol, columnHandle)))))
                .isEqualTo(new Cardinality(Range.atLeast(0L)));

        assertThat(extractCardinality(
                planBuilder.rowNumber(
                        ImmutableList.of(symbol),
                        Optional.of(2),
                        rowNumber,
                        planBuilder.values(3, symbol))))
                .isEqualTo(new Cardinality(Range.closed(2L, 3L)));

        assertThat(extractCardinality(
                planBuilder.rowNumber(
                        ImmutableList.of(symbol),
                        Optional.of(1),
                        rowNumber,
                        planBuilder.values(3, symbol))))
                .isEqualTo(new Cardinality(Range.closed(1L, 3L)));

        assertThat(extractCardinality(
                planBuilder.rowNumber(
                        ImmutableList.of(),
                        Optional.empty(),
                        rowNumber,
                        planBuilder.values(3, symbol))))
                .isEqualTo(new Cardinality(Range.singleton(3L)));
    }
}
