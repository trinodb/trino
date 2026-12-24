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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.trino.RowPagesBuilder;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.toTypes;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.math.BigInteger.ONE;
import static java.math.BigInteger.TEN;
import static java.math.BigInteger.TWO;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

final class TestV2DecimalAggregation
{
    private static final PlanNodeId ID = new PlanNodeId("decimal");
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-decimal-%s"));
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION);
    private int nextPipeline;

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"1,0", "18,2", "19,2", "38,0", "38,38"})
    void testPrecisionBoundaries(int precision, int scale)
            throws Exception
    {
        var type = createDecimalType(precision, scale);
        var maximum = TEN.pow(precision).subtract(ONE);
        var negative = new SqlDecimal(maximum.negate(), precision, scale);
        // At precision 38 both partial sums overflow 128 bits. Their carries
        // cancel in the final sum and the negative half rounds away from zero.
        var input = rowPagesBuilder(type)
                .row(negative)
                .row(negative)
                .pageBreak()
                .row(new SqlDecimal(maximum, precision, scale))
                .row(new SqlDecimal(maximum.subtract(TWO), precision, scale));
        var expected = rowPagesBuilder(createDecimalType(38, scale), type, BIGINT)
                .row(SqlDecimal.of(-2, 38, scale), SqlDecimal.of(-1, precision, scale), 4L);
        assertAggregation(input, ImmutableList.of(call("sum", type, 0), call("avg", type, 0), call("count", type, 0)), expected);
    }

    private record Call(TestingAggregationFunction function, List<Integer> arguments) {}

    private static Call call(String name, DecimalType type, int channel)
    {
        TestingAggregationFunction function = FUNCTIONS.getAggregateFunction(name, fromTypes(type));
        assertThat(function.getIntermediateType()).isEqualTo(name.equals("count") ? BIGINT : VARBINARY);
        return new Call(function, ImmutableList.of(channel));
    }

    private void assertAggregation(RowPagesBuilder input, List<Call> calls, RowPagesBuilder expected)
            throws Exception
    {
        var partials = ImmutableList.<AggregatorFactory>builder();
        var finals = ImmutableList.<AggregatorFactory>builder();
        for (int index = 0; index < calls.size(); index++) {
            Call call = calls.get(index);
            partials.add(call.function().createAggregatorFactory(PARTIAL, call.arguments(), OptionalInt.empty()));
            finals.add(call.function().createAggregatorFactory(FINAL, ImmutableList.of(index), OptionalInt.empty()));
        }
        List<AggregatorFactory> partialFactories = partials.build();
        List<AggregatorFactory> finalFactories = finals.build();
        List<Type> stateTypes = toTypes(ImmutableList.of(), partialFactories);
        assertThat(toTypes(ImmutableList.of(), finalFactories)).isEqualTo(expected.getTypes());

        try (var scheduler = FairScheduler.newInstance(1)) {
            var serde = createTestingPagesSerdeFactory();
            var serializer = serde.createSerializer(Optional.empty());
            var deserializer = serde.createDeserializer(Optional.empty());
            List<Page> states = new ArrayList<>();
            OperatorFactory partial = GlobalAggregationOperator.createOperatorFactory(1, ID, partialFactories, false);
            for (Page page : input.build()) {
                for (int channel = 0; channel < page.getChannelCount(); channel++) {
                    if (input.getTypes().get(channel) instanceof DecimalType type) {
                        assertThat(page.getBlock(channel).getUnderlyingValueBlock()).isInstanceOf(type.isShort() ? LongArrayBlock.class : Int128ArrayBlock.class);
                    }
                }
                Page state = getOnlyElement(run(scheduler, partial, ImmutableList.of(page)));
                Page copy = deserializer.deserialize(serializer.serialize(state));
                assertPageEquals(stateTypes, copy, state);
                states.add(copy);
            }
            assertThat(states).hasSizeGreaterThan(1);
            List<Page> result = run(scheduler, GlobalAggregationOperator.createOperatorFactory(1, ID, finalFactories, false), states);
            assertEqualsIgnoreOrder(
                    toMaterializedResult(expected.getTypes(), result).getMaterializedRows(),
                    toMaterializedResult(expected.getTypes(), expected.build()).getMaterializedRows());
        }
    }

    private List<Page> run(FairScheduler scheduler, OperatorFactory factory, List<Page> pages)
            throws Exception
    {
        var driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        var source = ValuesSource.createOperatorFactory(0, ID, pages);
        List<Page> result = new ArrayList<>();
        var sink = new EndpointFactory<Sink>(2, ID, "collect", _ -> collectPages(result));
        TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(factory), sink, () -> {
            source.close();
            sink.close();
        }).awaitSuccess();
        return result;
    }
}
