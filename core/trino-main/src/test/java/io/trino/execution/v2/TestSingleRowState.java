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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createBlockOfReals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createShortDecimalsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

final class TestSingleRowState
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final Symbol MASK = new Symbol(BOOLEAN, "mask");

    /// Adjacent rows form a group of the final step, so extremes are paired to not overflow
    static List<Arguments> supportedAggregations()
    {
        ValueBlock bigints = createLongsBlock(null, 3L, -3L, 0L, Long.MAX_VALUE, Long.MIN_VALUE);
        ValueBlock doubles = createDoublesBlock(null, 1.5, -0.0, null, -0.0, -0.0, Double.NaN, -2.5, Double.MAX_VALUE, -Double.MAX_VALUE, Double.MIN_VALUE, Double.NEGATIVE_INFINITY);
        ValueBlock reals = createBlockOfReals(null, 1.1f, -0.0f, null, -0.0f, -0.0f, Float.NaN, -2.5f, Float.MAX_VALUE, -Float.MAX_VALUE, Float.MIN_VALUE, Float.NEGATIVE_INFINITY);
        ValueBlock shortDecimals = createShortDecimalsBlock(null, "1.23", "-1.23", "0.00", "9999999999999999.99", "-9999999999999999.99");
        ValueBlock longDecimals = createLongDecimalsBlock(
                null,
                "1.23",
                "-1.23",
                "0.00",
                // Just below and just above the low word
                "184467440737095516.15",
                "184467440737095516.16",
                "999999999999999999999999999999999999.99",
                "-999999999999999999999999999999999999.99");
        ValueBlock booleans = createBooleansBlock(null, true, false, true, false, null);
        ValueBlock varchars = createStringsBlock(null, "b", "", "longer than twelve bytes", "a", null);
        Type shortDecimal = createDecimalType(18, 2);
        Type longDecimal = createDecimalType(38, 2);
        return ImmutableList.of(
                arguments("count", ImmutableList.of(), bigints),
                arguments("count", ImmutableList.of(VARCHAR), varchars),
                arguments("sum", ImmutableList.of(BIGINT), bigints),
                arguments("sum", ImmutableList.of(DOUBLE), doubles),
                arguments("sum", ImmutableList.of(REAL), reals),
                arguments("sum", ImmutableList.of(shortDecimal), shortDecimals),
                arguments("sum", ImmutableList.of(longDecimal), longDecimals),
                arguments("avg", ImmutableList.of(BIGINT), bigints),
                arguments("avg", ImmutableList.of(DOUBLE), doubles),
                arguments("avg", ImmutableList.of(shortDecimal), shortDecimals),
                arguments("avg", ImmutableList.of(longDecimal), longDecimals),
                arguments("min", ImmutableList.of(DOUBLE), doubles),
                arguments("max", ImmutableList.of(VARCHAR), varchars),
                arguments("any_value", ImmutableList.of(longDecimal), longDecimals),
                arguments("arbitrary", ImmutableList.of(VARCHAR), varchars),
                arguments("bool_and", ImmutableList.of(BOOLEAN), booleans),
                arguments("every", ImmutableList.of(BOOLEAN), booleans),
                arguments("bool_or", ImmutableList.of(BOOLEAN), booleans));
    }

    @ParameterizedTest
    @MethodSource("supportedAggregations")
    void testStatesMatchAccumulator(String name, List<Type> argumentTypes, ValueBlock values)
    {
        TestingAggregationFunction function = FUNCTIONS.getAggregateFunction(name, fromTypes(argumentTypes));
        SingleRowState singleRowState = singleRowState(name, argumentTypes, Optional.empty()).orElseThrow();

        int count = values.getPositionCount();
        Block dictionary = DictionaryBlock.create(count, values, range(0, count).map(i -> count - 1 - i).toArray());
        List<Block> inputs = ImmutableList.of(
                values,
                values.getRegion(2, count - 2),
                values.getRegion(1, 1),
                dictionary,
                dictionary.getRegion(2, count - 2),
                RunLengthEncodedBlock.create(values.getRegion(0, 1), 4),
                RunLengthEncodedBlock.create(values.getRegion(1, 1), 4),
                RunLengthEncodedBlock.create(values.getRegion(2, 1), 4));
        for (Block input : inputs) {
            int positions = input.getPositionCount();
            Page arguments = argumentTypes.isEmpty() ? new Page(positions) : new Page(input);
            Block argument = argumentTypes.isEmpty() ? null : input;
            Block states = singleRowState.conversion()
                    .map(conversion -> conversion.convert(argument, positions))
                    .orElse(input);

            assertBlockEquals(function.getIntermediateType(), states, aggregate(function, PARTIAL, arguments, range(0, positions).toArray()));

            int[] pairs = range(0, positions).map(i -> i / 2).toArray();
            assertBlockEquals(
                    function.getFinalType(),
                    aggregate(function, FINAL, new Page(states), pairs),
                    aggregate(function, SINGLE, arguments, pairs));
        }
    }

    @Test
    void testAggregationsWithoutSingleRowState()
    {
        assertThat(singleRowState("max", ImmutableList.of(BIGINT), Optional.empty())).isPresent();
        assertThat(singleRowState("max", ImmutableList.of(BIGINT), Optional.of(MASK))).isEmpty();
        assertThat(singleRowState("max", ImmutableList.of(BIGINT, BIGINT), Optional.empty())).isEmpty();
        assertThat(singleRowState("count_if", ImmutableList.of(BOOLEAN), Optional.empty())).isEmpty();
        // Its state is row(bigint, double), the reverse of the other averages
        assertThat(singleRowState("avg", ImmutableList.of(REAL), Optional.empty())).isEmpty();
    }

    private static Optional<SingleRowState> singleRowState(String name, List<Type> argumentTypes, Optional<Symbol> mask)
    {
        List<Symbol> arguments = range(0, argumentTypes.size())
                .mapToObj(i -> new Symbol(argumentTypes.get(i), "argument" + i))
                .collect(toImmutableList());
        Aggregation aggregation = new Aggregation(
                FUNCTIONS.resolveFunction(name, fromTypes(argumentTypes)),
                arguments.stream().map(Symbol::toSymbolReference).collect(toImmutableList()),
                false,
                Optional.empty(),
                Optional.empty(),
                mask);
        Type stateType = FUNCTIONS.getAggregateFunction(name, fromTypes(argumentTypes)).getIntermediateType();
        return SingleRowState.forAggregation(aggregation, PARTIAL, stateType, new ChannelLayout(arguments));
    }

    private static Block aggregate(TestingAggregationFunction function, Step step, Page input, int[] groupIds)
    {
        int groupCount = groupIds[groupIds.length - 1] + 1;
        var aggregator = function.createAggregatorFactory(step, range(0, input.getChannelCount()).boxed().collect(toImmutableList()), OptionalInt.empty())
                .createGroupedAggregator(new AggregationMetrics());
        aggregator.processPage(groupCount, groupIds, input);
        BlockBuilder output = aggregator.getType().createBlockBuilder(null, groupCount);
        for (int group = 0; group < groupCount; group++) {
            aggregator.evaluate(group, output);
        }
        return output.build();
    }
}
