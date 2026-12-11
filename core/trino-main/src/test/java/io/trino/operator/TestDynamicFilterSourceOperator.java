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
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.DynamicFilterSourceConsumer;
import io.trino.sql.planner.LocalDynamicFilterConsumer;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import org.assertj.core.api.AbstractLongAssert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createBlockOfReals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createColorRepeatBlock;
import static io.trino.block.BlockAssertions.createColorSequenceBlock;
import static io.trino.block.BlockAssertions.createDoubleRepeatBlock;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongRepeatBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createSequenceBlockOfReal;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.OperatorAssertion.finishOperator;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.OperatorAssertion.toPagesPartial;
import static io.trino.spi.predicate.Range.equal;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.type.ColorType.COLOR;
import static java.lang.Float.floatToRawIntBits;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;

@TestInstance(TestInstance.Lifecycle.PER_METHOD)
public class TestDynamicFilterSourceOperator
{
    private TypeOperators typeOperators;
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;
    private PipelineContext pipelineContext;

    private ImmutableList.Builder<TupleDomain<DynamicFilterId>> partitions;
    private boolean consumerCollectionComplete;

    @BeforeEach
    public void setUp()
    {
        typeOperators = new TypeOperators();
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
        pipelineContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false);

        partitions = ImmutableList.builder();
    }

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    private void verifyPassthrough(Operator operator, List<Type> types, Page... pages)
    {
        verifyPassthrough(operator, types, Arrays.asList(pages));
    }

    private void verifyPassthrough(Operator operator, List<Type> types, List<Page> pages)
    {
        List<Page> inputPages = ImmutableList.copyOf(pages);
        List<Page> outputPages = toPages(operator, inputPages.iterator());
        MaterializedResult actual = toMaterializedResult(types, outputPages);
        MaterializedResult expected = toMaterializedResult(types, inputPages);
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    private OperatorFactory createOperatorFactory(DynamicFilterSourceOperator.Channel... buildChannels)
    {
        return createOperatorFactory(100, DataSize.of(10, KILOBYTE), 1_000_000, Arrays.asList(buildChannels));
    }

    private OperatorFactory createOperatorFactory(
            int maxFilterDistinctValues,
            DataSize maxFilterSize,
            int minMaxCollectionLimit,
            Iterable<DynamicFilterSourceOperator.Channel> buildChannels)
    {
        DynamicFilterSourceConsumer consumer = new DynamicFilterSourceConsumer()
        {
            @Override
            public void addPartition(TupleDomain<DynamicFilterId> tupleDomain)
            {
                partitions.add(tupleDomain);
            }

            @Override
            public void setPartitionCount(int partitionCount) {}

            @Override
            public boolean isDomainCollectionComplete()
            {
                return consumerCollectionComplete;
            }
        };
        return createOperatorFactory(consumer, maxFilterDistinctValues, maxFilterSize, minMaxCollectionLimit, buildChannels);
    }

    private OperatorFactory createOperatorFactory(
            DynamicFilterSourceConsumer consumer,
            int maxFilterDistinctValues,
            DataSize maxFilterSize,
            int minMaxCollectionLimit,
            Iterable<DynamicFilterSourceOperator.Channel> buildChannels)
    {
        return new DynamicFilterSourceOperator.DynamicFilterSourceOperatorFactory(
                0,
                new PlanNodeId("PLAN_NODE_ID"),
                consumer,
                ImmutableList.copyOf(buildChannels),
                maxFilterDistinctValues,
                maxFilterSize,
                minMaxCollectionLimit,
                typeOperators);
    }

    private Operator createOperator(OperatorFactory operatorFactory)
    {
        return operatorFactory.createOperator(pipelineContext.addDriverContext());
    }

    private static DynamicFilterSourceOperator.Channel channel(int index, Type type)
    {
        return new DynamicFilterSourceOperator.Channel(new DynamicFilterId(Integer.toString(index)), type, index);
    }

    private static AbstractLongAssert<?> assertMemory(Operator operator)
    {
        return assertThat(operator.getOperatorContext().getOperatorMemoryContext().getUserMemory());
    }

    private void assertDynamicFilters(int maxFilterDistinctValues, List<Type> types, List<Page> pages, List<TupleDomain<DynamicFilterId>> expectedTupleDomains)
            throws Exception
    {
        assertDynamicFilters(maxFilterDistinctValues, DataSize.of(10, KILOBYTE), 1_000_000, types, pages, expectedTupleDomains);
    }

    private void assertDynamicFilters(
            int maxFilterDistinctValues,
            DataSize maxFilterSize,
            int minMaxCollectionLimit,
            List<Type> types,
            List<Page> pages,
            List<TupleDomain<DynamicFilterId>> expectedTupleDomains)
            throws Exception
    {
        List<DynamicFilterSourceOperator.Channel> buildChannels = IntStream.range(0, types.size())
                .mapToObj(i -> channel(i, types.get(i)))
                .collect(toImmutableList());
        OperatorFactory operatorFactory = createOperatorFactory(maxFilterDistinctValues, maxFilterSize, minMaxCollectionLimit, buildChannels);
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(operator, types, pages);
            operatorFactory.noMoreOperators();
            assertThat(operator.getOperatorContext().getOperatorMemoryContext().getUserMemory()).isEqualTo(0);
            assertThat(partitions.build()).isEqualTo(expectedTupleDomains);
        }
    }

    @Test
    public void testCollectMultipleOperators()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory(channel(0, BIGINT));

        try (Operator op1 = createOperator(operatorFactory)) { // will finish before noMoreOperators()
            verifyPassthrough(
                    op1,
                    ImmutableList.of(BIGINT),
                    new Page(createLongsBlock(1, 2)),
                    new Page(createLongsBlock(3, 5)));
        }

        try (Operator op2 = createOperator(operatorFactory)) { // will finish after noMoreOperators()
            operatorFactory.noMoreOperators();
            assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                    TupleDomain.withColumnDomains(ImmutableMap.of(
                            new DynamicFilterId("0"), Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L, 5L))))));

            verifyPassthrough(
                    op2,
                    ImmutableList.of(BIGINT),
                    new Page(createLongsBlock(2, 3)),
                    new Page(createLongsBlock(1, 4)));

            assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                    TupleDomain.withColumnDomains(ImmutableMap.of(
                            new DynamicFilterId("0"), Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L, 5L)))),
                    TupleDomain.withColumnDomains(ImmutableMap.of(
                            new DynamicFilterId("0"), Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L, 4L))))));
        }
    }

    @Test
    public void testCollectMultipleColumns()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory(channel(0, BOOLEAN), channel(1, DOUBLE));
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(BOOLEAN, DOUBLE),
                    new Page(createBooleansBlock(true, 2), createDoublesBlock(1.5, 3.0)),
                    new Page(createBooleansBlock(false, 1), createDoublesBlock(4.5)));
        }
        operatorFactory.noMoreOperators();

        assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.multipleValues(BOOLEAN, ImmutableList.of(true, false)),
                        new DynamicFilterId("1"), Domain.multipleValues(DOUBLE, ImmutableList.of(1.5, 3.0, 4.5))))));
    }

    @Test
    public void testCollectOnlyFirstColumn()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory(channel(0, BOOLEAN));
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(BOOLEAN, DOUBLE),
                    new Page(createBooleansBlock(true, 2), createDoublesBlock(1.5, 3.0)),
                    new Page(createBooleansBlock(false, 1), createDoublesBlock(4.5)));
        }
        operatorFactory.noMoreOperators();

        assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.multipleValues(BOOLEAN, ImmutableList.of(true, false))))));
    }

    @Test
    public void testCollectOnlyLastColumn()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory(channel(1, DOUBLE));
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(BOOLEAN, DOUBLE),
                    new Page(createBooleansBlock(true, 2), createDoublesBlock(1.5, 3.0)),
                    new Page(createBooleansBlock(false, 1), createDoublesBlock(4.5)));
        }
        operatorFactory.noMoreOperators();

        assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("1"), Domain.multipleValues(DOUBLE, ImmutableList.of(1.5, 3.0, 4.5))))));
    }

    @Test
    public void testCollectWithNulls()
            throws Exception
    {
        BlockBuilder blockBuilder = INTEGER.createFixedSizeBlockBuilder(3);
        INTEGER.writeInt(blockBuilder, 3);
        blockBuilder.appendNull();
        INTEGER.writeInt(blockBuilder, 4);
        Block blockWithNulls = blockBuilder.build();

        OperatorFactory operatorFactory = createOperatorFactory(channel(0, INTEGER));
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(INTEGER),
                    new Page(createIntsBlock(1, 2, 3)),
                    new Page(blockWithNulls),
                    new Page(createIntsBlock(4, 5)));
        }
        operatorFactory.noMoreOperators();

        assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.of(INTEGER, 1L, 2L, 3L, 4L, 5L), true)))));
    }

    @Test
    public void testCollectWithDoubleNaN()
            throws Exception
    {
        BlockBuilder input = DOUBLE.createFixedSizeBlockBuilder(10);
        DOUBLE.writeDouble(input, 42.0);
        DOUBLE.writeDouble(input, Double.NaN);

        OperatorFactory operatorFactory = createOperatorFactory(channel(0, DOUBLE));
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(DOUBLE),
                    new Page(input.build()));
        }
        operatorFactory.noMoreOperators();

        assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.multipleValues(DOUBLE, ImmutableList.of(42.0))))));
    }

    @Test
    public void testCollectWithRealNaN()
            throws Exception
    {
        BlockBuilder input = REAL.createFixedSizeBlockBuilder(10);
        REAL.writeLong(input, floatToRawIntBits(42.0f));
        REAL.writeLong(input, floatToRawIntBits(Float.NaN));

        OperatorFactory operatorFactory = createOperatorFactory(channel(0, REAL));
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(REAL),
                    new Page(input.build()));
        }
        operatorFactory.noMoreOperators();

        assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.multipleValues(REAL, ImmutableList.of((long) floatToRawIntBits(42.0f)))))));
    }

    @Test
    public void testCollectTooMuchRowsDouble()
            throws Exception
    {
        int maxDistinctValues = 100;
        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(DOUBLE),
                ImmutableList.of(
                        new Page(createDoubleSequenceBlock(0, maxDistinctValues + 1)),
                        new Page(createDoubleRepeatBlock(Double.NaN, maxDistinctValues + 1))),
                ImmutableList.of(TupleDomain.all()));
    }

    @Test
    public void testCollectTooMuchRowsReal()
            throws Exception
    {
        int maxDistinctValues = 100;
        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(REAL),
                ImmutableList.of(
                        new Page(createSequenceBlockOfReal(0, maxDistinctValues + 1)),
                        new Page(createBlockOfReals(Collections.nCopies(maxDistinctValues + 1, Float.NaN)))),
                ImmutableList.of(TupleDomain.all()));
    }

    @Test
    public void testCollectTooMuchRowsNonOrderable()
            throws Exception
    {
        int maxDistinctValues = 100;
        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(COLOR),
                ImmutableList.of(new Page(createColorSequenceBlock(0, maxDistinctValues + 1))),
                ImmutableList.of(TupleDomain.all()));
    }

    @Test
    public void testCollectTooMuchRowsCompletesBeforeFinish()
            throws Exception
    {
        int maxDistinctValues = 100;
        OperatorFactory operatorFactory = createOperatorFactory(maxDistinctValues, DataSize.of(10, KILOBYTE), 1_000_000, ImmutableList.of(channel(0, DOUBLE)));
        try (Operator operator = createOperator(operatorFactory)) {
            operator.addInput(new Page(createDoubleSequenceBlock(0, maxDistinctValues + 1)));
            assertThat(partitions.build()).isEqualTo(ImmutableList.of(TupleDomain.all()));
            assertMemory(operator).isZero();

            operator.getOutput();
            operator.finish();
            operatorFactory.noMoreOperators();
            assertThat(partitions.build()).isEqualTo(ImmutableList.of(TupleDomain.all()));
        }
    }

    @Test
    public void testMultipleColumnsCollectTooMuchRowsCompletesBeforeFinish()
            throws Exception
    {
        int maxDistinctValues = 100;
        OperatorFactory operatorFactory = createOperatorFactory(maxDistinctValues, DataSize.of(10, KILOBYTE), 1_000_000, ImmutableList.of(channel(0, DOUBLE), channel(1, DOUBLE)));
        try (Operator operator = createOperator(operatorFactory)) {
            operator.addInput(new Page(
                    createDoubleSequenceBlock(0, maxDistinctValues + 1),
                    createDoubleRepeatBlock(1.0, maxDistinctValues + 1)));
            operator.getOutput();
            assertThat(partitions.build()).isEmpty();
            assertMemory(operator).isPositive();

            operator.addInput(new Page(
                    createDoubleRepeatBlock(1.0, maxDistinctValues + 1),
                    createDoubleSequenceBlock(0, maxDistinctValues + 1)));
            assertThat(partitions.build()).isEqualTo(ImmutableList.of(TupleDomain.all()));
            assertMemory(operator).isZero();

            operator.getOutput();
            operator.finish();
            operatorFactory.noMoreOperators();
            assertThat(partitions.build()).isEqualTo(ImmutableList.of(TupleDomain.all()));
        }
    }

    @Test
    public void testCollectRowsNonOrderable()
            throws Exception
    {
        int maxDistinctValues = 100;
        Block block = createColorSequenceBlock(0, maxDistinctValues / 2);
        ImmutableList.Builder<Object> values = ImmutableList.builder();
        for (int position = 0; position < block.getPositionCount(); ++position) {
            values.add(readNativeValue(COLOR, block, position));
        }

        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(COLOR),
                ImmutableList.of(new Page(block)),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.copyOf(COLOR, values.build()), false)))));
    }

    @Test
    public void testCollectNoFilters()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory();
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(BIGINT),
                    new Page(createLongsBlock(1, 2, 3)));
        }
        operatorFactory.noMoreOperators();
        assertThat(partitions.build()).isEqualTo(ImmutableList.of(TupleDomain.all()));
    }

    @Test
    public void testCollectEmptyBuildSide()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory(channel(0, BIGINT));
        try (Operator operator = createOperator(operatorFactory)) {
            verifyPassthrough(
                    operator,
                    ImmutableList.of(BIGINT));
        }
        operatorFactory.noMoreOperators();
        assertThat(partitions.build()).isEqualTo(ImmutableList.of(TupleDomain.none()));
    }

    @Test
    public void testSingleColumnCollectMinMaxRangeWhenTooManyPositions()
            throws Exception
    {
        int maxDistinctValues = 100;
        Page largePage = new Page(createLongSequenceBlock(0, maxDistinctValues + 1));

        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(BIGINT),
                ImmutableList.of(largePage),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(
                                ValueSet.ofRanges(range(BIGINT, 0L, true, (long) maxDistinctValues, true)),
                                false)))));
    }

    @Test
    public void testMultipleColumnsCollectBelowDistinctValuesLimit()
            throws Exception
    {
        int maxDistinctValues = 101;
        Page largePage = new Page(
                createLongSequenceBlock(0, 101),
                createLongSequenceBlock(100, 201),
                createLongSequenceBlock(200, 301));

        List<TupleDomain<DynamicFilterId>> expectedTupleDomains = ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(
                                ValueSet.copyOf(BIGINT, LongStream.rangeClosed(0L, 100L).boxed().collect(toImmutableList())),
                                false),
                        new DynamicFilterId("1"), Domain.create(
                                ValueSet.copyOf(BIGINT, LongStream.rangeClosed(100L, 200L).boxed().collect(toImmutableList())),
                                false),
                        new DynamicFilterId("2"), Domain.create(
                                ValueSet.copyOf(BIGINT, LongStream.rangeClosed(200L, 300L).boxed().collect(toImmutableList())),
                                false))));
        assertDynamicFilters(maxDistinctValues, ImmutableList.of(BIGINT, BIGINT, BIGINT), ImmutableList.of(largePage), expectedTupleDomains);
    }

    @Test
    public void testMultipleColumnsBothSetAndRangeWhenTooManyDistinctValues()
            throws Exception
    {
        int maxDistinctValues = 100;
        Page largePage = new Page(
                createLongSequenceBlock(0, 101),
                createColorRepeatBlock(100, 101),
                createLongRepeatBlock(200, 101));

        List<TupleDomain<DynamicFilterId>> expectedTupleDomains = ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.ofRanges(
                                range(BIGINT, 0L, true, 100L, true)), false),
                        new DynamicFilterId("1"), Domain.singleValue(COLOR, 100L),
                        new DynamicFilterId("2"), Domain.create(ValueSet.ofRanges(
                                equal(BIGINT, 200L)), false))));
        assertDynamicFilters(maxDistinctValues, ImmutableList.of(BIGINT, COLOR, BIGINT), ImmutableList.of(largePage), expectedTupleDomains);
    }

    @Test
    public void testMultipleColumnsSingleSetWithNoRangeWhenTooManyDistinctValues()
            throws Exception
    {
        int maxDistinctValues = 100;
        Page largePage = new Page(
                createLongSequenceBlock(0, 101),
                createColorRepeatBlock(100, 101),
                createLongRepeatBlock(200, 101));

        List<TupleDomain<DynamicFilterId>> expectedTupleDomains = ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("1"), Domain.singleValue(COLOR, 100L),
                        new DynamicFilterId("2"), Domain.singleValue(BIGINT, 200L))));
        assertDynamicFilters(maxDistinctValues, DataSize.of(10, KILOBYTE), 100, ImmutableList.of(BIGINT, COLOR, BIGINT), ImmutableList.of(largePage), expectedTupleDomains);
    }

    @Test
    public void testMultipleColumnsCollectMinMaxWithNulls()
            throws Exception
    {
        int maxDistinctValues = 100;
        Page largePage = new Page(
                createLongsBlock(Collections.nCopies(100, null)),
                createLongSequenceBlock(200, 301));

        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(largePage),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.onlyNull(BIGINT),
                        new DynamicFilterId("1"), Domain.create(
                                ValueSet.ofRanges(range(BIGINT, 200L, true, 300L, true)),
                                false)))));
    }

    @Test
    public void testSingleColumnCollectMinMaxRangeWhenTooManyBytes()
            throws Exception
    {
        DataSize maxSize = DataSize.of(10, KILOBYTE);
        long maxByteSize = maxSize.toBytes();
        String largeText = "A".repeat((int) maxByteSize + 1);
        Page largePage = new Page(createStringsBlock(largeText));

        assertDynamicFilters(
                100,
                maxSize,
                100,
                ImmutableList.of(VARCHAR),
                ImmutableList.of(largePage),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(
                                ValueSet.ofRanges(range(VARCHAR, utf8Slice(largeText), true, utf8Slice(largeText), true)),
                                false)))));
    }

    @Test
    public void testCollectMinMaxAfterOverflowOnNullsOnly()
            throws Exception
    {
        String largeText = "B".repeat(10_000);
        OperatorFactory operatorFactory = createOperatorFactory(100, DataSize.ofBytes(1), 1_000_000, ImmutableList.of(channel(0, VARCHAR)));
        try (Operator operator = createOperator(operatorFactory)) {
            toPagesPartial(operator, ImmutableList.of(new Page(createStringsBlock(null, null))).iterator());
            toPagesPartial(operator, ImmutableList.of(new Page(createStringsBlock(largeText))).iterator());
            assertMemory(operator).isGreaterThan(2L * largeText.length());

            toPagesPartial(operator, ImmutableList.of(new Page(createStringsBlock("A"))).iterator());
            assertMemory(operator)
                    .isGreaterThan(largeText.length())
                    .isLessThan(2L * largeText.length());
            finishOperator(operator);
            operatorFactory.noMoreOperators();
            assertThat(partitions.build()).isEqualTo(ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                    new DynamicFilterId("0"), Domain.create(
                            ValueSet.ofRanges(range(VARCHAR, utf8Slice("A"), true, utf8Slice(largeText), true)),
                            true)))));
        }
    }

    @Test
    public void testMultipleColumnsCollectMinMaxRangeWhenTooManyBytes()
            throws Exception
    {
        DataSize maxSize = DataSize.of(10, KILOBYTE);
        long maxByteSize = maxSize.toBytes();
        String largeTextA = "A".repeat((int) (maxByteSize / 2) + 1);
        String largeTextB = "B".repeat((int) (maxByteSize / 2) + 1);
        Page largePage = new Page(createStringsBlock(largeTextA), createStringsBlock(largeTextB));

        List<TupleDomain<DynamicFilterId>> expectedTupleDomains = ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.ofRanges(
                                range(VARCHAR, utf8Slice(largeTextA), true, utf8Slice(largeTextA), true)), false),
                        new DynamicFilterId("1"), Domain.create(ValueSet.ofRanges(
                                range(VARCHAR, utf8Slice(largeTextB), true, utf8Slice(largeTextB), true)), false))));
        assertDynamicFilters(
                100,
                maxSize,
                100,
                ImmutableList.of(VARCHAR, VARCHAR),
                ImmutableList.of(largePage),
                expectedTupleDomains);
    }

    @Test
    public void testCollectMultipleLargePages()
            throws Exception
    {
        int maxDistinctValues = 100;
        Page page1 = new Page(createLongSequenceBlock(50, 151));
        Page page2 = new Page(createLongSequenceBlock(0, 101));
        Page page3 = new Page(createLongSequenceBlock(100, 201));

        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(BIGINT),
                ImmutableList.of(page1, page2, page3),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(
                                ValueSet.ofRanges(range(BIGINT, 0L, true, 200L, true)),
                                false)))));
    }

    @Test
    public void testCollectDeduplication()
            throws Exception
    {
        int maxDistinctValues = 100;
        Page largePage = new Page(createLongRepeatBlock(7, maxDistinctValues * 10)); // lots of zeros
        Page nullsPage = new Page(createLongsBlock(Arrays.asList(new Long[maxDistinctValues * 10]))); // lots of nulls

        assertDynamicFilters(
                maxDistinctValues,
                ImmutableList.of(BIGINT),
                ImmutableList.of(largePage, nullsPage),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.of(BIGINT, 7L), true)))));
    }

    @Test
    public void testIntegerDistinctValuesFitInFilterSize()
            throws Exception
    {
        // limits of a partitioned join
        int distinctValues = 16_000;
        assertDynamicFilters(
                20_000,
                DataSize.of(200, KILOBYTE),
                30_000,
                ImmutableList.of(INTEGER),
                ImmutableList.of(new Page(createIntsBlock(IntStream.range(0, distinctValues).boxed().collect(toImmutableList())))),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.multipleValues(INTEGER, LongStream.range(0, distinctValues).boxed().collect(toImmutableList()))))));
    }

    @Test
    public void testBigintDistinctValuesExceedFilterSize()
            throws Exception
    {
        int distinctValues = 16_000;
        assertDynamicFilters(
                20_000,
                DataSize.of(200, KILOBYTE),
                30_000,
                ImmutableList.of(BIGINT),
                ImmutableList.of(new Page(createLongSequenceBlock(-1, distinctValues))),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.ofRanges(range(BIGINT, -1L, true, distinctValues - 1L, true)), false)))));
    }

    @Test
    public void testBigintZeroExceedsDistinctValues()
            throws Exception
    {
        assertDynamicFilters(
                2,
                ImmutableList.of(BIGINT),
                ImmutableList.of(new Page(createLongsBlock(5, 9, 0))),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.ofRanges(range(BIGINT, 0L, true, 9L, true)), false)))));
    }

    @Test
    public void testCollectBigintDictionaryAndRunLengthEncoded()
            throws Exception
    {
        assertDynamicFilters(
                100,
                ImmutableList.of(BIGINT),
                bigintDictionaryAndRunLengthEncodedPages(),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.of(BIGINT, 0L, 3L, 5L, 7L), true)))));
    }

    @Test
    public void testCollectBigintMinMaxDictionaryAndRunLengthEncoded()
            throws Exception
    {
        // the first page exceeds the distinct values, so the others only update the range
        assertDynamicFilters(
                1,
                ImmutableList.of(BIGINT),
                ImmutableList.<Page>builder()
                        .add(new Page(createLongsBlock(4, 6)))
                        .addAll(bigintDictionaryAndRunLengthEncodedPages())
                        .build(),
                ImmutableList.of(TupleDomain.withColumnDomains(ImmutableMap.of(
                        new DynamicFilterId("0"), Domain.create(ValueSet.ofRanges(range(BIGINT, 0L, true, 7L, true)), true)))));
    }

    private static List<Page> bigintDictionaryAndRunLengthEncodedPages()
    {
        // 99 is in the dictionary, but no position uses it
        Block dictionary = createLongsBlock(3L, null, 99L, 5L, 0L);
        return ImmutableList.of(
                new Page(DictionaryBlock.create(6, dictionary, new int[] {3, 0, 1, 0, 4, 3})),
                new Page(RunLengthEncodedBlock.create(BIGINT, 7L, 10)),
                new Page(RunLengthEncodedBlock.create(BIGINT, null, 10)));
    }

    @Test
    public void testCollectMinMaxLimitSinglePage()
            throws Exception
    {
        int maxDistinctValues = 100;
        assertDynamicFilters(
                maxDistinctValues,
                DataSize.of(10, KILOBYTE),
                2 * maxDistinctValues,
                ImmutableList.of(BIGINT),
                ImmutableList.of(new Page(createLongSequenceBlock(0, (2 * maxDistinctValues) + 1))),
                ImmutableList.of(TupleDomain.all()));
    }

    @Test
    public void testCollectMinMaxLimitMultiplePages()
            throws Exception
    {
        int maxDistinctValues = 100;
        assertDynamicFilters(
                maxDistinctValues,
                DataSize.of(10, KILOBYTE),
                (2 * maxDistinctValues) + 1,
                ImmutableList.of(BIGINT),
                ImmutableList.of(
                        new Page(createLongSequenceBlock(0, maxDistinctValues + 1)),
                        new Page(createLongSequenceBlock(0, maxDistinctValues + 1))),
                ImmutableList.of(TupleDomain.all()));
    }

    @Test
    public void testMemoryUsage()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory(channel(0, BIGINT), channel(1, BIGINT));
        try (Operator operator = createOperator(operatorFactory)) {
            assertMemory(operator).isZero();

            // Builders are allocated on first input, so measure initial memory after one page
            List<Page> inputPages = ImmutableList.of(new Page(
                    createLongsBlock(51),
                    createLongsBlock(200)));
            toPagesPartial(operator, inputPages.iterator());
            final long initialMemoryUsage = operator.getOperatorContext().getOperatorMemoryContext().getUserMemory();
            assertThat(initialMemoryUsage).isPositive();

            inputPages = ImmutableList.of(new Page(
                    createLongSequenceBlock(51, 151),
                    createLongRepeatBlock(200, 100)));
            toPagesPartial(operator, inputPages.iterator());
            long baseMemoryUsage = operator.getOperatorContext().getOperatorMemoryContext().getUserMemory();
            // Hashtable for the first channel has grown
            assertThat(baseMemoryUsage)
                    .isGreaterThan(initialMemoryUsage);

            inputPages = ImmutableList.of(new Page(
                    createLongSequenceBlock(0, 51),
                    createLongSequenceBlock(51, 101)));
            toPagesPartial(operator, inputPages.iterator());
            long firstChannelStoppedMemoryUsage = operator.getOperatorContext().getOperatorMemoryContext().getUserMemory();
            // First channel stops collecting distinct values, so memory will decrease below the initial value since hashtable is freed
            assertThat(firstChannelStoppedMemoryUsage)
                    .isGreaterThan(0)
                    .isLessThan(initialMemoryUsage);

            toPagesPartial(operator, inputPages.iterator());
            // No change in distinct values
            assertThat(operator.getOperatorContext().getOperatorMemoryContext().getUserMemory()).isEqualTo(firstChannelStoppedMemoryUsage);

            inputPages = ImmutableList.of(new Page(
                    createLongSequenceBlock(0, 51),
                    createLongSequenceBlock(0, 51)));
            toPagesPartial(operator, inputPages.iterator());
            // Second channel stops collecting distinct values, so memory will decrease further
            assertThat(operator.getOperatorContext().getOperatorMemoryContext().getUserMemory())
                    .isGreaterThan(0)
                    .isLessThan(firstChannelStoppedMemoryUsage);

            finishOperator(operator);
            operatorFactory.noMoreOperators();
            assertThat(partitions.build()).isEqualTo(ImmutableList.of(
                    TupleDomain.withColumnDomains(ImmutableMap.of(
                            new DynamicFilterId("0"), Domain.create(
                                    ValueSet.ofRanges(range(BIGINT, 0L, true, 150L, true)),
                                    false),
                            new DynamicFilterId("1"), Domain.create(
                                    ValueSet.ofRanges(range(BIGINT, 0L, true, 200L, true)),
                                    false)))));
        }
    }

    @Test
    public void testStopCollectionWhenConsumerIsComplete()
            throws Exception
    {
        OperatorFactory operatorFactory = createOperatorFactory(channel(0, BIGINT), channel(1, BIGINT));
        try (Operator stopsOnInput = createOperator(operatorFactory);
                Operator stopsOnFirstInput = createOperator(operatorFactory);
                Operator stopsOnFinish = createOperator(operatorFactory)) {
            stopsOnInput.addInput(new Page(createLongsBlock(1, 2), createLongsBlock(11, 12)));
            assertThat(stopsOnInput.getOutput()).isNotNull();
            stopsOnFinish.addInput(new Page(createLongsBlock(7, 8), createLongsBlock(17, 18)));
            assertThat(stopsOnFinish.getOutput()).isNotNull();
            assertMemory(stopsOnFinish).isPositive();
            assertMemory(stopsOnInput).isPositive();
            assertMemory(stopsOnFirstInput).isZero();

            consumerCollectionComplete = true;
            Page firstInputPage = new Page(createLongsBlock(3, 4), createLongsBlock(13, 14));
            stopsOnFirstInput.addInput(firstInputPage);
            assertThat(stopsOnFirstInput.getOutput()).isSameAs(firstInputPage);
            assertMemory(stopsOnFirstInput).isZero();

            Page inputPage = new Page(createLongsBlock(5, 6), createLongsBlock(15, 16));
            stopsOnInput.addInput(inputPage);
            assertThat(stopsOnInput.getOutput()).isSameAs(inputPage);
            assertMemory(stopsOnInput).isZero();

            stopsOnFinish.finish();
            assertThat(stopsOnFinish.isFinished()).isTrue();
            assertMemory(stopsOnFinish).isZero();

            stopsOnFirstInput.finish();
            stopsOnInput.finish();
            operatorFactory.noMoreOperators();
            assertThat(stopsOnFirstInput.isFinished()).isTrue();
            assertThat(stopsOnInput.isFinished()).isTrue();
            assertThat(partitions.build()).isEmpty();
        }
    }

    @Test
    public void testStopCollectionAfterOtherOperatorSendsAll()
            throws Exception
    {
        int maxDistinctValues = 100;
        DynamicFilterId filterId = new DynamicFilterId("0");
        List<Map<DynamicFilterId, Domain>> collectedDomains = new ArrayList<>();
        LocalDynamicFilterConsumer consumer = new LocalDynamicFilterConsumer(
                ImmutableMap.of(filterId, 0),
                ImmutableMap.of(filterId, DOUBLE),
                ImmutableList.of(collectedDomains::add),
                DataSize.of(10, KILOBYTE));
        OperatorFactory operatorFactory = createOperatorFactory(consumer, maxDistinctValues, DataSize.of(10, KILOBYTE), 1_000_000, ImmutableList.of(channel(0, DOUBLE)));
        try (Operator overflowing = createOperator(operatorFactory);
                Operator other = createOperator(operatorFactory)) {
            other.addInput(new Page(createDoublesBlock(1.0, 2.0)));
            other.getOutput();
            assertMemory(other).isPositive();

            overflowing.addInput(new Page(createDoubleSequenceBlock(0, maxDistinctValues + 1)));
            overflowing.getOutput();
            assertThat(consumer.isDomainCollectionComplete()).isTrue();

            Page page = new Page(createDoublesBlock(3.0, 4.0));
            other.addInput(page);
            assertThat(other.getOutput()).isSameAs(page);
            assertMemory(other).isZero();

            overflowing.finish();
            other.finish();
            operatorFactory.noMoreOperators();
            assertThat(collectedDomains).isEqualTo(ImmutableList.of(ImmutableMap.of(filterId, Domain.all(DOUBLE))));
        }
    }
}
