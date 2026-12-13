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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.connector.TestingColumnHandle;
import io.trino.operator.TopNOperator.DynamicFilterProducer;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestTopNOperator
{
    private static final ColumnHandle COLUMN = new TestingColumnHandle("column");

    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;
    private DriverContext driverContext;
    private OrderingCompiler orderingCompiler;

    @BeforeEach
    public void setUp()
    {
        orderingCompiler = new OrderingCompiler(new TypeOperators());
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
        driverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    @AfterEach
    public void tearDown()
    {
        orderingCompiler = null;
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testSingleFieldKey()
    {
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .row(1L, 0.1)
                .row(2L, 0.2)
                .pageBreak()
                .row(-1L, -0.1)
                .row(4L, 0.4)
                .pageBreak()
                .row(5L, 0.5)
                .row(4L, 0.41)
                .row(6L, 0.6)
                .pageBreak()
                .build();

        OperatorFactory operatorFactory = topNOperatorFactory(
                ImmutableList.of(BIGINT, DOUBLE),
                2,
                ImmutableList.of(0),
                ImmutableList.of(DESC_NULLS_LAST));

        MaterializedResult expected = resultBuilder(BIGINT, DOUBLE)
                .row(6L, 0.6)
                .row(5L, 0.5)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected);
    }

    @Test
    public void testMultiFieldKey()
    {
        List<Page> input = rowPagesBuilder(VARCHAR, BIGINT)
                .row("a", 1L)
                .row("b", 2L)
                .pageBreak()
                .row("f", 3L)
                .row("a", 4L)
                .pageBreak()
                .row("d", 5L)
                .row("d", 7L)
                .row("e", 6L)
                .build();

        OperatorFactory operatorFactory = topNOperatorFactory(
                ImmutableList.of(VARCHAR, BIGINT),
                3,
                ImmutableList.of(0, 1),
                ImmutableList.of(DESC_NULLS_LAST, DESC_NULLS_LAST));

        MaterializedResult expected = MaterializedResult.resultBuilder(VARCHAR, BIGINT)
                .row("f", 3L)
                .row("e", 6L)
                .row("d", 7L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected);
    }

    @Test
    public void testReverseOrder()
    {
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .row(1L, 0.1)
                .row(2L, 0.2)
                .pageBreak()
                .row(-1L, -0.1)
                .row(4L, 0.4)
                .pageBreak()
                .row(5L, 0.5)
                .row(4L, 0.41)
                .row(6L, 0.6)
                .pageBreak()
                .build();

        OperatorFactory operatorFactory = topNOperatorFactory(
                ImmutableList.of(BIGINT, DOUBLE),
                2,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST));

        MaterializedResult expected = resultBuilder(BIGINT, DOUBLE)
                .row(-1L, -0.1)
                .row(1L, 0.1)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected);
    }

    @Test
    public void testLimitZero()
            throws Exception
    {
        OperatorFactory factory = topNOperatorFactory(
                ImmutableList.of(BIGINT),
                0,
                ImmutableList.of(0),
                ImmutableList.of(DESC_NULLS_LAST));

        try (Operator operator = factory.createOperator(driverContext)) {
            assertThat(operator.getOutput()).isNull();
            assertThat(operator.isFinished()).isTrue();
            assertThat(operator.needsInput()).isFalse();
            assertThat(operator.getOutput()).isNull();
        }
    }

    @Test
    public void testExceedMemoryLimit()
            throws Exception
    {
        Page input = rowPagesBuilder(BIGINT)
                .row(1L)
                .buildPage();

        DriverContext smallDiverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.ofBytes(1))
                .addPipelineContext(0, true, true, false)
                .addDriverContext();

        OperatorFactory operatorFactory = topNOperatorFactory(
                ImmutableList.of(BIGINT),
                100,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST));
        try (Operator operator = operatorFactory.createOperator(smallDiverContext)) {
            operator.addInput(input);
            assertThatThrownBy(operator::getOutput)
                    .isInstanceOf(ExceededMemoryLimitException.class)
                    .hasMessageStartingWith("Query exceeded per-node memory limit of ");
        }
    }

    @Test
    public void testDynamicFilter()
            throws Exception
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        TopNDynamicFilter dynamicFilter = new TopNDynamicFilter(COLUMN, BIGINT, ASC_NULLS_LAST, new TypeOperators());
        OperatorFactory operatorFactory = topNOperatorFactory(
                types,
                2,
                ImmutableList.of(1, 0),
                ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST),
                Optional.of(new DynamicFilterProducer(dynamicFilter, 1)));

        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            // fewer than N rows are retained
            addInput(operator, rowPagesBuilder(types).row("a", 5L).build());
            assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();

            addInput(operator, rowPagesBuilder(types).row("b", 7L).row("c", null).build());
            assertBoundary(dynamicFilter, 7L);

            addInput(operator, rowPagesBuilder(types).row("d", 9L).row("e", 3L).build());
            assertBoundary(dynamicFilter, 5L);

            // a row with the same first sort key ranks higher on the second key, so the boundary is inclusive
            addInput(operator, rowPagesBuilder(types).row("0", 5L).build());
            assertBoundary(dynamicFilter, 5L);

            assertThat(finish(operator, types)).isEqualTo(resultBuilder(types)
                    .row("e", 3L)
                    .row("0", 5L)
                    .build());
        }
    }

    @Test
    public void testDynamicFilterSharedByOperators()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        TopNDynamicFilter dynamicFilter = new TopNDynamicFilter(COLUMN, BIGINT, DESC_NULLS_LAST, new TypeOperators());
        OperatorFactory operatorFactory = topNOperatorFactory(
                types,
                2,
                ImmutableList.of(0),
                ImmutableList.of(DESC_NULLS_LAST),
                Optional.of(new DynamicFilterProducer(dynamicFilter, 0)));
        PipelineContext pipelineContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false);

        try (Operator first = operatorFactory.createOperator(pipelineContext.addDriverContext());
                Operator second = operatorFactory.createOperator(pipelineContext.addDriverContext())) {
            addInput(first, rowPagesBuilder(types).row(10L).row(20L).build());
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                    COLUMN, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), false))));

            // the boundary of the second operator ranks lower, so it does not widen the filter
            addInput(second, rowPagesBuilder(types).row(1L).row(2L).build());
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                    COLUMN, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), false))));

            addInput(second, rowPagesBuilder(types).row(30L).row(40L).build());
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                    COLUMN, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 30L)), false))));

            // the filter does not change the result of an operator
            assertThat(finish(first, types)).isEqualTo(resultBuilder(types).row(20L).row(10L).build());
            assertThat(finish(second, types)).isEqualTo(resultBuilder(types).row(40L).row(30L).build());
        }
    }

    private static void addInput(Operator operator, List<Page> pages)
    {
        for (Page page : pages) {
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(page);
            assertThat(operator.getOutput()).isNull();
        }
    }

    private static MaterializedResult finish(Operator operator, List<Type> types)
    {
        operator.finish();
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        while (!operator.isFinished()) {
            Page page = operator.getOutput();
            if (page != null) {
                pages.add(page);
            }
        }
        return toMaterializedResult(types, pages.build());
    }

    private static void assertBoundary(TopNDynamicFilter dynamicFilter, long boundary)
    {
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                COLUMN, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, boundary)), false))));
    }

    private OperatorFactory topNOperatorFactory(
            List<Type> types,
            int n,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders)
    {
        return topNOperatorFactory(types, n, sortChannels, sortOrders, Optional.empty());
    }

    private OperatorFactory topNOperatorFactory(
            List<Type> types,
            int n,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders,
            Optional<DynamicFilterProducer> dynamicFilterProducer)
    {
        List<Type> sortTypes = sortChannels.stream()
                .map(types::get)
                .collect(toImmutableList());
        return TopNOperator.createOperatorFactory(
                0,
                new PlanNodeId("test"),
                types,
                n,
                orderingCompiler.compilePageWithPositionComparator(sortTypes, sortChannels, sortOrders),
                dynamicFilterProducer);
    }
}
