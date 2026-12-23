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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.UpdateMemory;
import io.trino.operator.aggregation.state.CompactableGroupedState;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout;
import io.trino.operator.aggregation.state.FlatStateFactory;
import io.trino.operator.aggregation.state.LongState;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.operator.window.InternalWindowIndex;
import io.trino.server.PluginManager;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.function.AggregationImplementation;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.IsolatedClass;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.aggregation.AccumulatorCompiler.generateAccumulatorFactory;
import static io.trino.operator.aggregation.AggregationFunctionAdapter.AggregationParameterKind.INPUT_CHANNEL;
import static io.trino.operator.aggregation.AggregationFunctionAdapter.AggregationParameterKind.STATE;
import static io.trino.operator.aggregation.AggregationFunctionAdapter.normalizeInputMethod;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_PICOS;
import static io.trino.util.Reflection.methodHandle;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestAccumulatorCompiler
{
    private static final AccumulatorStateFactory<LongState> STATE_FACTORY = StateCompiler.generateStateFactory(LongState.class);
    private static final AccumulatorStateSerializer<LongState> STATE_SERIALIZER = StateCompiler.generateStateSerializer(LongState.class);

    private static final MethodHandle INPUT = methodHandle(TestAccumulatorCompiler.class, "input", LongState.class, ValueBlock.class, int.class);
    private static final MethodHandle INPUT_ZERO_ARGUMENTS = methodHandle(TestAccumulatorCompiler.class, "inputZeroArguments", LongState.class);
    private static final MethodHandle INPUT_TWO_ARGUMENTS = methodHandle(TestAccumulatorCompiler.class, "inputTwoArguments", LongState.class, ValueBlock.class, int.class, ValueBlock.class, int.class);
    private static final MethodHandle INPUT_THREE_ARGUMENTS = methodHandle(TestAccumulatorCompiler.class, "inputThreeArguments", LongState.class, ValueBlock.class, int.class, ValueBlock.class, int.class, ValueBlock.class, int.class);
    private static final MethodHandle INPUT_FOUR_ARGUMENTS = methodHandle(TestAccumulatorCompiler.class, "inputFourArguments", LongState.class, ValueBlock.class, int.class, ValueBlock.class, int.class, ValueBlock.class, int.class, ValueBlock.class, int.class);
    private static final MethodHandle INPUT_FIVE_ARGUMENTS = methodHandle(TestAccumulatorCompiler.class, "inputFiveArguments", LongState.class, ValueBlock.class, int.class, ValueBlock.class, int.class, ValueBlock.class, int.class, ValueBlock.class, int.class, ValueBlock.class, int.class);
    private static final MethodHandle INPUT_WITH_LAMBDA = methodHandle(TestAccumulatorCompiler.class, "inputWithLambda", LongState.class, ValueBlock.class, int.class, LongUnaryOperator.class);
    private static final MethodHandle INPUT_TWO_STATES = methodHandle(TestAccumulatorCompiler.class, "inputTwoStates", LongState.class, LongState.class, ValueBlock.class, int.class);
    private static final MethodHandle INPUT_COMPACTABLE_TWO_STATES = methodHandle(TestAccumulatorCompiler.class, "inputCompactableTwoStates", TrackingCompactableState.class, LongState.class, ValueBlock.class, int.class);
    private static final MethodHandle INPUT_EIGHT = methodHandle(
            TestAccumulatorCompiler.class,
            "inputEight",
            LongState.class,
            ValueBlock.class,
            int.class,
            ValueBlock.class,
            int.class,
            ValueBlock.class,
            int.class,
            ValueBlock.class,
            int.class,
            ValueBlock.class,
            int.class,
            ValueBlock.class,
            int.class,
            ValueBlock.class,
            int.class,
            ValueBlock.class,
            int.class);
    private static final MethodHandle COMBINE = methodHandle(TestAccumulatorCompiler.class, "combine", LongState.class, LongState.class);
    private static final MethodHandle COMBINE_WITH_LAMBDA = methodHandle(TestAccumulatorCompiler.class, "combineWithLambda", LongState.class, LongState.class, LongUnaryOperator.class);
    private static final MethodHandle COMBINE_TWO_STATES = methodHandle(TestAccumulatorCompiler.class, "combineTwoStates", LongState.class, LongState.class, LongState.class, LongState.class);
    private static final MethodHandle COMBINE_COMPACTABLE_TWO_STATES = methodHandle(TestAccumulatorCompiler.class, "combineCompactableTwoStates", TrackingCompactableState.class, LongState.class, TrackingCompactableState.class, LongState.class);
    private static final MethodHandle OUTPUT = methodHandle(TestAccumulatorCompiler.class, "output", LongState.class, BlockBuilder.class);
    private static final MethodHandle OUTPUT_TWO_STATES = methodHandle(TestAccumulatorCompiler.class, "outputTwoStates", LongState.class, LongState.class, BlockBuilder.class);
    private static final MethodHandle OUTPUT_COMPACTABLE_TWO_STATES = methodHandle(TestAccumulatorCompiler.class, "outputCompactableTwoStates", TrackingCompactableState.class, LongState.class, BlockBuilder.class);

    @Test
    public void testAccumulatorCompilerForTypeSpecificObjectParameter()
    {
        testAccumulatorCompilerForTypeSpecificObjectParameter(true);
        testAccumulatorCompilerForTypeSpecificObjectParameter(false);
    }

    private void testAccumulatorCompilerForTypeSpecificObjectParameter(boolean specializedLoops)
    {
        TimestampType parameterType = TimestampType.TIMESTAMP_NANOS;
        assertThat(parameterType.getJavaType()).isEqualTo(LongTimestamp.class);
        assertGenerateAccumulator(LongTimestampAggregation.class, LongTimestampAggregationState.class, specializedLoops);
    }

    @Test
    public void testAccumulatorCompilerForTypeSpecificObjectParameterSeparateClassLoader()
            throws Exception
    {
        testAccumulatorCompilerForTypeSpecificObjectParameterSeparateClassLoader(true);
        testAccumulatorCompilerForTypeSpecificObjectParameterSeparateClassLoader(false);
    }

    private void testAccumulatorCompilerForTypeSpecificObjectParameterSeparateClassLoader(boolean specializedLoops)
            throws Exception
    {
        TimestampType parameterType = TimestampType.TIMESTAMP_NANOS;
        assertThat(parameterType.getJavaType()).isEqualTo(LongTimestamp.class);

        ClassLoader pluginClassLoader = PluginManager.createClassLoader("test", ImmutableList.of());
        Class<? extends AccumulatorState> stateInterface = IsolatedClass.isolateClass(
                pluginClassLoader,
                AccumulatorState.class,
                LongTimestampAggregationState.class,
                LongTimestampAggregation.class);
        assertThat(stateInterface.getClassLoader().getParent()).isSameAs(pluginClassLoader);
        assertThat(stateInterface.getCanonicalName()).isEqualTo(LongTimestampAggregationState.class.getCanonicalName());
        assertThat(stateInterface).isNotSameAs(LongTimestampAggregationState.class);
        Class<?> aggregation = stateInterface.getClassLoader().loadClass(LongTimestampAggregation.class.getName());
        assertThat(aggregation.getCanonicalName()).isEqualTo(LongTimestampAggregation.class.getCanonicalName());
        assertThat(aggregation).isNotSameAs(LongTimestampAggregation.class);

        assertGenerateAccumulator(aggregation, stateInterface, specializedLoops);
    }

    @Test
    public void testUngroupedSemanticsCopyMaskAndExceptionOrder()
    {
        for (boolean specializedLoops : new boolean[] {false, true}) {
            AccumulatorFactory factory = aggregation(1).compile(specializedLoops);
            Accumulator accumulator = factory.createAccumulator(ImmutableList.of());
            accumulator.addInput(page(1, 1, 2, 3), AggregationMask.createSelectAll(3));
            assertThat(evaluate(accumulator)).isEqualTo(6);

            Accumulator copy = accumulator.copy();
            accumulator.addInput(page(1, 4), AggregationMask.createSelectAll(1));
            assertThat(evaluate(accumulator)).isEqualTo(10);
            assertThat(evaluate(copy)).isEqualTo(6);

            Accumulator masked = factory.createAccumulator(ImmutableList.of());
            masked.addInput(page(1, 5, 7, 11), AggregationMask.createSelectedPositions(3, new int[] {0, 2}, 2));
            assertThat(evaluate(masked)).isEqualTo(16);

            Accumulator exceptional = factory.createAccumulator(ImmutableList.of());
            assertThatThrownBy(() -> exceptional.addInput(page(1, 2, -1, 5), AggregationMask.createSelectAll(3)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("negative input: -1");
            assertThat(evaluate(exceptional)).isEqualTo(2);
        }
    }

    @Test
    public void testGroupedIsolationCompactAndLambdaProvider()
    {
        for (boolean specializedLoops : new boolean[] {false, true}) {
            AccumulatorFactory factory = aggregation(1).compile(specializedLoops);
            GroupedAccumulator grouped = factory.createGroupedAccumulator(ImmutableList.of());
            grouped.setGroupCount(2);
            grouped.addInput(new int[] {0, 1, 0, 1}, page(1, 1, 10, 2, 20), AggregationMask.createSelectAll(4));
            assertThat(evaluate(grouped, 0)).isEqualTo(3);
            assertThat(evaluate(grouped, 1)).isEqualTo(30);
            grouped.prepareFinal(UpdateMemory.NOOP);
            assertThat(evaluate(grouped, 0)).isEqualTo(3);

            // Non-compactable state ignores compactIfNecessary without error
            LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
            grouped.compactIfNecessary(memoryContext);
            memoryContext.close();
        }

        // Compactable state mixed with non-compactable state delegates compactIfNecessary with exact LocalMemoryContext
        for (boolean specializedLoops : new boolean[] {false, true}) {
            List<LocalMemoryContext> recordedContexts = new ArrayList<>();
            AccumulatorFactory factory = compactableTwoStateAggregation(recordedContexts).compile(specializedLoops);
            GroupedAccumulator grouped = factory.createGroupedAccumulator(ImmutableList.of());
            grouped.setGroupCount(2);
            grouped.addInput(new int[] {0, 1, 0}, page(1, 2, 7, 3), AggregationMask.createSelectAll(3));
            assertThat(evaluate(grouped, 0)).isEqualTo(15);
            assertThat(evaluate(grouped, 1)).isEqualTo(21);

            LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("compact-test");
            grouped.compactIfNecessary(memoryContext);
            assertThat(recordedContexts).containsExactly(memoryContext);
            memoryContext.close();

            RowType intermediateType = RowType.anonymous(ImmutableList.of(BIGINT, BIGINT));
            BlockBuilder intermediateBuilder = intermediateType.createBlockBuilder(null, 2);
            grouped.evaluateIntermediate(0, intermediateBuilder);
            grouped.evaluateIntermediate(1, intermediateBuilder);
            Block intermediate = intermediateBuilder.build();

            GroupedAccumulator combined = factory.createGroupedIntermediateAccumulator(ImmutableList.of());
            combined.setGroupCount(2);
            combined.addIntermediate(new int[] {1, 0}, intermediate);
            assertThat(evaluate(combined, 1)).isEqualTo(15);
            assertThat(evaluate(combined, 0)).isEqualTo(21);
        }

        Accumulator lambdaAccumulator = aggregationWithLambda().compile(true)
                .createAccumulator(ImmutableList.of(() -> (LongUnaryOperator) value -> value * 3));
        lambdaAccumulator.addInput(page(1, 2, 4), AggregationMask.createSelectAll(2));
        assertThat(evaluate(lambdaAccumulator)).isEqualTo(18);
        Accumulator lambdaCopy = lambdaAccumulator.copy();
        lambdaAccumulator.addInput(page(1, 1), AggregationMask.createSelectAll(1));
        lambdaCopy.addInput(page(1, 5), AggregationMask.createSelectAll(1));
        assertThat(evaluate(lambdaAccumulator)).isEqualTo(21);
        assertThat(evaluate(lambdaCopy)).isEqualTo(33);
    }

    @Test
    public void testLambdaProviderEvaluationMatchesSpecializedLoop()
    {
        for (boolean specializedLoops : new boolean[] {false, true}) {
            AtomicInteger calls = new AtomicInteger();
            Supplier<Object> provider = () -> {
                calls.incrementAndGet();
                return (LongUnaryOperator) value -> value * 2;
            };
            AccumulatorFactory factory = aggregationWithLambda().compile(specializedLoops);
            Accumulator accumulator = factory.createAccumulator(ImmutableList.of(provider));

            accumulator.addInput(page(1, 1, 2, 3), AggregationMask.createSelectAll(3));
            assertThat(calls).hasValue(1);
            accumulator.addInput(page(1, 4, 5, 6), AggregationMask.createSelectedPositions(3, new int[] {1}, 1));
            assertThat(calls).hasValue(2);
            accumulator.addInput(page(1, 7, 8, 9), AggregationMask.createSelectNone(3));
            assertThat(calls).hasValue(3);
            assertThat(evaluate(accumulator)).isEqualTo(22);

            GroupedAccumulator grouped = factory.createGroupedAccumulator(ImmutableList.of(provider));
            grouped.setGroupCount(2);
            grouped.addInput(new int[] {0, 1, 0}, page(1, 10, 20, 30), AggregationMask.createSelectedPositions(3, new int[] {0, 2}, 2));
            assertThat(calls).hasValue(4);
            grouped.addInput(new int[] {0, 1, 0}, page(1, 10, 20, 30), AggregationMask.createSelectNone(3));
            assertThat(calls).hasValue(5);
            assertThat(evaluate(grouped, 0)).isEqualTo(80);

            Accumulator exceptional = factory.createAccumulator(ImmutableList.of((Supplier<Object>) () -> {
                throw new IllegalStateException("provider failure");
            }));
            assertThatThrownBy(() -> exceptional.addInput(page(1, -1), AggregationMask.createSelectNone(1)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("provider failure");
        }
    }

    @Test
    public void testMultiStateIntermediateAndWindowCopy()
    {
        AccumulatorFactory factory = twoStateAggregation().compile(true);
        Accumulator accumulator = factory.createAccumulator(ImmutableList.of());
        accumulator.addInput(page(1, 1, 2), AggregationMask.createSelectAll(2));
        assertThat(evaluate(accumulator)).isEqualTo(9);

        RowType intermediateType = RowType.anonymous(ImmutableList.of(BIGINT, BIGINT));
        BlockBuilder intermediateBuilder = intermediateType.createBlockBuilder(null, 1);
        accumulator.evaluateIntermediate(intermediateBuilder);
        Block intermediate = intermediateBuilder.build();

        Accumulator combined = factory.createIntermediateAccumulator(ImmutableList.of());
        combined.addIntermediate(intermediate);
        assertThat(evaluate(combined)).isEqualTo(9);

        Accumulator accumulatorCopy = accumulator.copy();
        accumulator.addInput(page(1, 4), AggregationMask.createSelectAll(1));
        assertThat(evaluate(accumulator)).isEqualTo(21);
        assertThat(evaluate(accumulatorCopy)).isEqualTo(9);

        WindowAccumulator window = aggregation(1).compileWindow().apply(ImmutableList.of());
        window.addInput(new BlockWindowIndex(block(1, 2, 3, 4)), 1, 3);
        assertThat(evaluate(window)).isEqualTo(9);
        WindowAccumulator windowCopy = window.copy();
        window.addInput(new BlockWindowIndex(block(5)), 0, 0);
        assertThat(evaluate(window)).isEqualTo(14);
        assertThat(evaluate(windowCopy)).isEqualTo(9);
    }

    @Test
    public void testGroupedAccumulatorOverCallerStates()
    {
        for (boolean specializedLoops : new boolean[] {false, true}) {
            // the states of two aggregations in one flat row, as hash aggregation lays them out
            FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(nCopies(3, (FlatStateFactory<?>) STATE_FACTORY)).orElseThrow();
            List<GroupedAccumulatorState> states = layout.createStates(layout.createRows());
            GroupedAccumulator twoStates = twoStateAggregation().compile(specializedLoops).createGroupedAccumulator(ImmutableList.of(), states.subList(0, 2));
            GroupedAccumulator lambda = aggregationWithLambda().compile(specializedLoops)
                    .createGroupedAccumulator(ImmutableList.of(() -> (LongUnaryOperator) value -> value * 5), states.subList(2, 3));
            for (GroupedAccumulator grouped : ImmutableList.of(twoStates, lambda)) {
                grouped.setGroupCount(2);
                grouped.addInput(new int[] {0, 1, 0}, page(1, 1, 10, 2), AggregationMask.createSelectAll(3));
            }
            assertThat(evaluate(twoStates, 0)).isEqualTo(9);
            assertThat(evaluate(twoStates, 1)).isEqualTo(30);
            assertThat(evaluate(lambda, 0)).isEqualTo(15);
            assertThat(evaluate(lambda, 1)).isEqualTo(50);
        }
    }

    @Test
    public void testGroupedAccumulatorRejectsMismatchedState()
    {
        // a state that does not implement its descriptor's interface fails when the accumulator is created
        AccumulatorFactory factory = twoStateAggregation().compile(true);
        List<GroupedAccumulatorState> mismatched = ImmutableList.of(
                (GroupedAccumulatorState) STATE_FACTORY.createGroupedState(),
                (GroupedAccumulatorState) new TrackingCompactableStateFactory(new ArrayList<>()).createGroupedState());
        assertThatThrownBy(() -> factory.createGroupedAccumulator(ImmutableList.of(), mismatched))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("State 1 is not a " + LongState.class.getName());
    }

    @Test
    public void testWideStateCopiesStayBelowJvmParameterLimit()
    {
        int stateCount = 85;
        TestAggregation aggregation = wideStateAggregation(stateCount);
        AccumulatorFactory factory = aggregation.compile(true);

        Accumulator accumulator = factory.createAccumulator(ImmutableList.of());
        GroupedAccumulator grouped = factory.createGroupedAccumulator(ImmutableList.of());
        WindowAccumulator window = aggregation.compileWindow().apply(ImmutableList.of());

        accumulator.addInput(page(1, 5), AggregationMask.createSelectAll(1));
        Accumulator accumulatorCopy = accumulator.copy();
        accumulator.addInput(page(1, 7), AggregationMask.createSelectAll(1));
        assertThat(evaluate(accumulator)).isEqualTo(12);
        assertThat(evaluate(accumulatorCopy)).isEqualTo(5);

        grouped.setGroupCount(1);
        grouped.addInput(new int[] {0}, page(1, 11), AggregationMask.createSelectAll(1));
        assertThat(evaluate(grouped, 0)).isEqualTo(11);

        window.addInput(new BlockWindowIndex(block(13)), 0, 0);
        WindowAccumulator windowCopy = window.copy();
        window.addInput(new BlockWindowIndex(block(17)), 0, 0);
        assertThat(evaluate(window)).isEqualTo(30);
        assertThat(evaluate(windowCopy)).isEqualTo(13);
    }

    @Test
    public void testWindowConstructorPreservesNullProviderBehavior()
    {
        WindowAccumulator window = aggregation(1).compileWindow().apply(null);
        window.addInput(new BlockWindowIndex(block(1)), 0, 0);
        assertThat(evaluate(window)).isEqualTo(1);
    }

    @Test
    public void testArgumentScalingAcrossSpecializedCutoff()
    {
        for (boolean specializedLoops : new boolean[] {false, true}) {
            AccumulatorFactory zeroArgFactory = zeroArgumentAggregation().compile(specializedLoops);
            Accumulator zeroArg = zeroArgFactory.createAccumulator(ImmutableList.of());
            zeroArg.addInput(new Page(3), AggregationMask.createSelectAll(3));
            zeroArg.addInput(new Page(3), AggregationMask.createSelectedPositions(3, new int[] {0, 2}, 2));
            assertThat(evaluate(zeroArg)).isEqualTo(5);

            GroupedAccumulator groupedZeroArg = zeroArgFactory.createGroupedAccumulator(ImmutableList.of());
            groupedZeroArg.setGroupCount(2);
            groupedZeroArg.addInput(new int[] {0, 1, 0}, new Page(3), AggregationMask.createSelectAll(3));
            assertThat(evaluate(groupedZeroArg, 0)).isEqualTo(2);
            assertThat(evaluate(groupedZeroArg, 1)).isEqualTo(1);
        }

        // Covers max specialized arity (5), first generic fallback arity (6), and a wide arity (64)
        for (int arguments : new int[] {5, 6, 64}) {
            AccumulatorFactory factory = aggregation(arguments).compile(true);
            Accumulator accumulator = factory.createAccumulator(ImmutableList.of());
            accumulator.addInput(page(arguments, 11), AggregationMask.createSelectAll(1));
            assertThat(evaluate(accumulator)).as("arguments=%s", arguments).isEqualTo(11);
        }
    }

    @Test
    public void testWideMixedEncodingConsumesEveryChannel()
    {
        Accumulator accumulator = eightArgumentAggregation().compile(true).createAccumulator(ImmutableList.of());
        accumulator.addInput(mixedPage(8, 3), AggregationMask.createSelectAll(3));
        assertThat(evaluate(accumulator)).isEqualTo(84_018);
    }

    @Test
    public void testSpecializedAndGenericEncodingShapesMatch()
    {
        int positions = 128;
        AggregationMask all = AggregationMask.createSelectAll(positions);
        int[] selectedPositions = IntStream.range(0, positions).filter(position -> position % 8 == 0).toArray();
        AggregationMask selected = AggregationMask.createSelectedPositions(positions, selectedPositions, selectedPositions.length);

        TestAggregation aggregation = consumingAggregation(5);
        AccumulatorFactory specializedFactory = aggregation.compile(true);
        AccumulatorFactory genericFactory = aggregation.compile(false);
        for (String shape : ImmutableList.of("VVVVV", "DDDDD", "RRRRR", "VDRDV", "RVDVR", "DRVDR")) {
            Page page = encodedPage(shape, positions);
            for (AggregationMask mask : ImmutableList.of(all, selected)) {
                Accumulator specialized = specializedFactory.createAccumulator(ImmutableList.of());
                Accumulator generic = genericFactory.createAccumulator(ImmutableList.of());
                specialized.addInput(page, mask);
                generic.addInput(page, mask);
                assertThat(evaluate(specialized)).as("shape %s mask %s", shape, mask).isEqualTo(evaluate(generic));
            }
        }
    }

    private static <S extends AccumulatorState, A> void assertGenerateAccumulator(Class<A> aggregation, Class<S> stateInterface, boolean specializedLoops)
    {
        AccumulatorStateSerializer<S> stateSerializer = StateCompiler.generateStateSerializer(stateInterface);
        AccumulatorStateFactory<S> stateFactory = StateCompiler.generateStateFactory(stateInterface);

        BoundSignature signature = new BoundSignature(
                builtinFunctionName("longTimestampAggregation"),
                RealType.REAL,
                ImmutableList.of(TIMESTAMP_PICOS));
        MethodHandle inputFunction = methodHandle(aggregation, "input", stateInterface, LongTimestamp.class);
        inputFunction = normalizeInputMethod(inputFunction, signature, STATE, INPUT_CHANNEL);
        MethodHandle combineFunction = methodHandle(aggregation, "combine", stateInterface, stateInterface);
        MethodHandle outputFunction = methodHandle(aggregation, "output", stateInterface, BlockBuilder.class);
        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(inputFunction)
                .combineFunction(combineFunction)
                .outputFunction(outputFunction)
                .accumulatorStateDescriptor(stateInterface, stateSerializer, stateFactory)
                .build();
        FunctionNullability functionNullability = new FunctionNullability(false, ImmutableList.of(false));

        // test if we can compile aggregation
        AccumulatorFactory accumulatorFactory = generateAccumulatorFactory(signature, implementation, functionNullability, specializedLoops);
        assertThat(accumulatorFactory).isNotNull();

        // compile window aggregation
        var actual = AccumulatorCompiler.generateWindowAccumulatorClass(signature, implementation, functionNullability);
        assertThat(actual).isNotNull();
        WindowAccumulator windowAccumulator = actual.apply(ImmutableList.of());
        // call the functions to ensure that the code does not reference the wrong state
        windowAccumulator.addInput(new TestWindowIndex(), 0, 5);
        windowAccumulator.output(new LongArrayBlockBuilder(null, 1));

        TestingAggregationFunction aggregationFunction = new TestingAggregationFunction(
                ImmutableList.of(TIMESTAMP_PICOS),
                ImmutableList.of(BIGINT),
                BIGINT,
                accumulatorFactory);
        assertThat(AggregationTestUtils.aggregation(aggregationFunction, createPage(1234))).isEqualTo(1234L);

        // a sparse mask, and one that selects every position
        assertGroupedRangeAdds(accumulatorFactory, stateSerializer, AggregationMask.createSelectedPositions(10, new int[] {1, 2, 3, 8, 9}, 5), 2L, 3L);
        assertGroupedRangeAdds(accumulatorFactory, stateSerializer, AggregationMask.createSelectAll(10), 4L, 6L);
    }

    // a grouped accumulator adds the selected positions of each range, including a range with none,
    // as it adds the whole page, for raw and intermediate input
    private static void assertGroupedRangeAdds(AccumulatorFactory accumulatorFactory, AccumulatorStateSerializer<?> stateSerializer, AggregationMask mask, long group0, long group1)
    {
        Page page = createPage(10);
        int[] groupIds = {1, 1, 0, 1, 0, 1, 0, 1, 0, 1};

        GroupedAccumulator wholePage = accumulatorFactory.createGroupedAccumulator(ImmutableList.of());
        wholePage.setGroupCount(2);
        wholePage.addInput(groupIds, page, mask);
        GroupedAccumulator ranges = accumulatorFactory.createGroupedAccumulator(ImmutableList.of());
        ranges.setGroupCount(2);
        ranges.addInput(groupIds, page, mask, 0, 4);
        ranges.addInput(groupIds, page, mask, 4, 8);
        ranges.addInput(groupIds, page, mask, 8, 10);
        assertThat(evaluateFinal(wholePage)).containsExactly(group0, group1);
        assertThat(evaluateFinal(ranges)).containsExactly(group0, group1);

        BlockBuilder intermediate = stateSerializer.getSerializedType().createBlockBuilder(null, 2);
        wholePage.evaluateIntermediate(0, intermediate);
        wholePage.evaluateIntermediate(1, intermediate);
        Block intermediateBlock = intermediate.build();
        GroupedAccumulator merged = accumulatorFactory.createGroupedIntermediateAccumulator(ImmutableList.of());
        merged.setGroupCount(2);
        merged.addIntermediate(new int[] {1, 0}, intermediateBlock, 0, 1);
        merged.addIntermediate(new int[] {1, 0}, intermediateBlock, 1, 1);
        merged.addIntermediate(new int[] {1, 0}, intermediateBlock, 1, 2);
        assertThat(evaluateFinal(merged)).containsExactly(group1, group0);
    }

    private static List<Long> evaluateFinal(GroupedAccumulator accumulator)
    {
        BlockBuilder output = BIGINT.createBlockBuilder(null, 2);
        accumulator.evaluateFinal(0, output);
        accumulator.evaluateFinal(1, output);
        Block block = output.build();
        return ImmutableList.of(BIGINT.getLong(block, 0), BIGINT.getLong(block, 1));
    }

    private static Page createPage(int count)
    {
        Block timestampSequenceBlock = createTimestampSequenceBlock(count);
        return new Page(timestampSequenceBlock.getPositionCount(), timestampSequenceBlock);
    }

    private static Block createTimestampSequenceBlock(int count)
    {
        BlockBuilder builder = TIMESTAMP_PICOS.createFixedSizeBlockBuilder(count);
        for (int i = 0; i < count; i++) {
            TIMESTAMP_PICOS.writeObject(builder, new LongTimestamp(i, i));
        }
        return builder.build();
    }

    private static TestAggregation aggregation(int argumentCount)
    {
        MethodHandle input = INPUT;
        if (argumentCount > 1) {
            Class<?>[] additionalParameters = new Class<?>[(argumentCount - 1) * 2];
            for (int index = 0; index < additionalParameters.length; index += 2) {
                additionalParameters[index] = ValueBlock.class;
                additionalParameters[index + 1] = int.class;
            }
            input = MethodHandles.dropArguments(input, input.type().parameterCount(), additionalParameters);
        }

        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(input)
                .combineFunction(COMBINE)
                .outputFunction(OUTPUT)
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .build();
        return new TestAggregation(signature(argumentCount, false), implementation, nullability(argumentCount, false));
    }

    private static TestAggregation zeroArgumentAggregation()
    {
        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(INPUT_ZERO_ARGUMENTS)
                .combineFunction(COMBINE)
                .outputFunction(OUTPUT)
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .build();
        return new TestAggregation(signature(0, false), implementation, nullability(0, false));
    }

    private static TestAggregation aggregationWithLambda()
    {
        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(INPUT_WITH_LAMBDA)
                .combineFunction(COMBINE_WITH_LAMBDA)
                .outputFunction(OUTPUT)
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .lambdaInterfaces(LongUnaryOperator.class)
                .build();
        return new TestAggregation(signature(1, true), implementation, nullability(1, true));
    }

    private static TestAggregation consumingAggregation(int argumentCount)
    {
        MethodHandle input = switch (argumentCount) {
            case 1 -> INPUT;
            case 2 -> INPUT_TWO_ARGUMENTS;
            case 3 -> INPUT_THREE_ARGUMENTS;
            case 4 -> INPUT_FOUR_ARGUMENTS;
            case 5 -> INPUT_FIVE_ARGUMENTS;
            default -> throw new IllegalArgumentException("argumentCount must be between one and five");
        };
        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(input)
                .combineFunction(COMBINE)
                .outputFunction(OUTPUT)
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .build();
        return new TestAggregation(signature(argumentCount, false), implementation, nullability(argumentCount, false));
    }

    private static TestAggregation twoStateAggregation()
    {
        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(INPUT_TWO_STATES)
                .combineFunction(COMBINE_TWO_STATES)
                .outputFunction(OUTPUT_TWO_STATES)
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .build();
        return new TestAggregation(signature(1, false), implementation, nullability(1, false));
    }

    private static TestAggregation compactableTwoStateAggregation(List<LocalMemoryContext> compactionContexts)
    {
        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(INPUT_COMPACTABLE_TWO_STATES)
                .combineFunction(COMBINE_COMPACTABLE_TWO_STATES)
                .outputFunction(OUTPUT_COMPACTABLE_TWO_STATES)
                .accumulatorStateDescriptor(
                        TrackingCompactableState.class,
                        new TrackingCompactableStateSerializer(),
                        new TrackingCompactableStateFactory(compactionContexts))
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .build();
        return new TestAggregation(signature(1, false), implementation, nullability(1, false));
    }

    private static TestAggregation wideStateAggregation(int stateCount)
    {
        MethodHandle input = MethodHandles.dropArguments(INPUT, 1, nCopies(stateCount - 1, LongState.class));
        MethodHandle combine = MethodHandles.dropArguments(COMBINE, 1, nCopies(stateCount - 1, LongState.class));
        combine = MethodHandles.dropArguments(combine, combine.type().parameterCount(), nCopies(stateCount - 1, LongState.class));
        MethodHandle output = MethodHandles.dropArguments(OUTPUT, 1, nCopies(stateCount - 1, LongState.class));

        AggregationImplementation.Builder implementation = AggregationImplementation.builder()
                .inputFunction(input)
                .combineFunction(combine)
                .outputFunction(output);
        for (int index = 0; index < stateCount; index++) {
            implementation.accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY);
        }
        return new TestAggregation(signature(1, false), implementation.build(), nullability(1, false));
    }

    private static TestAggregation eightArgumentAggregation()
    {
        AggregationImplementation implementation = AggregationImplementation.builder()
                .inputFunction(INPUT_EIGHT)
                .combineFunction(COMBINE)
                .outputFunction(OUTPUT)
                .accumulatorStateDescriptor(LongState.class, STATE_SERIALIZER, STATE_FACTORY)
                .build();
        return new TestAggregation(signature(8, false), implementation, nullability(8, false));
    }

    private static BoundSignature signature(int argumentCount, boolean lambda)
    {
        ImmutableList.Builder<Type> arguments = ImmutableList.builder();
        arguments.addAll(nCopies(argumentCount, BIGINT));
        if (lambda) {
            arguments.add(new FunctionType(ImmutableList.of(BIGINT), BIGINT));
        }
        return new BoundSignature(builtinFunctionName("test_accumulator_" + argumentCount), BIGINT, arguments.build());
    }

    private static FunctionNullability nullability(int argumentCount, boolean lambda)
    {
        return new FunctionNullability(false, nCopies(argumentCount + (lambda ? 1 : 0), false));
    }

    private static Page page(int argumentCount, long... values)
    {
        Block block = block(values);
        return new Page(values.length, nCopies(argumentCount, block).toArray(Block[]::new));
    }

    private static Page mixedPage(int argumentCount, int positions)
    {
        Block[] blocks = new Block[argumentCount];
        for (int channel = 0; channel < blocks.length; channel++) {
            int channelIndex = channel;
            long[] values = LongStream.range(0, positions)
                    .map(position -> channelIndex * 1_000L + position)
                    .toArray();
            ValueBlock valueBlock = block(values).getUnderlyingValueBlock();
            blocks[channel] = switch (channel % 3) {
                case 0 -> valueBlock;
                case 1 -> DictionaryBlock.create(positions, valueBlock, IntStream.range(0, positions).map(position -> positions - position - 1).toArray());
                case 2 -> RunLengthEncodedBlock.create(valueBlock.getSingleValueBlock(0), positions);
                default -> throw new AssertionError();
            };
        }
        return new Page(positions, blocks);
    }

    private static Page encodedPage(String shape, int positions)
    {
        Block[] blocks = new Block[shape.length()];
        for (int channel = 0; channel < blocks.length; channel++) {
            int channelIndex = channel;
            long[] values = LongStream.range(0, positions)
                    .map(position -> ((channelIndex + 1) * 1_000L) + position + 1)
                    .toArray();
            ValueBlock valueBlock = block(values).getUnderlyingValueBlock();
            blocks[channel] = switch (shape.charAt(channel)) {
                case 'V' -> valueBlock;
                case 'D' -> DictionaryBlock.create(positions, valueBlock, IntStream.range(0, positions).map(position -> positions - position - 1).toArray());
                case 'R' -> RunLengthEncodedBlock.create(valueBlock.getSingleValueBlock(positions / 2), positions);
                default -> throw new IllegalArgumentException("Unsupported block encoding: " + shape.charAt(channel));
            };
        }
        return new Page(positions, blocks);
    }

    private static Block block(long... values)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(values.length);
        for (long value : values) {
            BIGINT.writeLong(builder, value);
        }
        return builder.build();
    }

    private static long evaluate(Accumulator accumulator)
    {
        assertThat(accumulator.prepareFinal(UpdateMemory.NOOP)).isTrue();
        BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(1);
        accumulator.evaluateFinal(output);
        return BIGINT.getLong(output.build(), 0);
    }

    private static long evaluate(GroupedAccumulator accumulator, int groupId)
    {
        BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(1);
        accumulator.evaluateFinal(groupId, output);
        return BIGINT.getLong(output.build(), 0);
    }

    private static long evaluate(WindowAccumulator accumulator)
    {
        BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(1);
        accumulator.output(output);
        return BIGINT.getLong(output.build(), 0);
    }

    public static void input(LongState state, ValueBlock block, int position)
    {
        long value = BIGINT.getLong(block, position);
        if (value < 0) {
            throw new IllegalArgumentException("negative input: " + value);
        }
        state.setValue(state.getValue() + value);
    }

    public static void inputZeroArguments(LongState state)
    {
        state.setValue(state.getValue() + 1);
    }

    public static void inputWithLambda(LongState state, ValueBlock block, int position, LongUnaryOperator lambda)
    {
        state.setValue(state.getValue() + lambda.applyAsLong(BIGINT.getLong(block, position)));
    }

    public static void inputTwoArguments(LongState state, ValueBlock block0, int position0, ValueBlock block1, int position1)
    {
        state.setValue(state.getValue() + BIGINT.getLong(block0, position0) + BIGINT.getLong(block1, position1));
    }

    public static void inputThreeArguments(LongState state, ValueBlock block0, int position0, ValueBlock block1, int position1, ValueBlock block2, int position2)
    {
        state.setValue(state.getValue() + BIGINT.getLong(block0, position0) + BIGINT.getLong(block1, position1) + BIGINT.getLong(block2, position2));
    }

    public static void inputFourArguments(LongState state, ValueBlock block0, int position0, ValueBlock block1, int position1, ValueBlock block2, int position2, ValueBlock block3, int position3)
    {
        state.setValue(state.getValue() + BIGINT.getLong(block0, position0) + BIGINT.getLong(block1, position1) + BIGINT.getLong(block2, position2) + BIGINT.getLong(block3, position3));
    }

    public static void inputFiveArguments(
            LongState state,
            ValueBlock block0,
            int position0,
            ValueBlock block1,
            int position1,
            ValueBlock block2,
            int position2,
            ValueBlock block3,
            int position3,
            ValueBlock block4,
            int position4)
    {
        state.setValue(state.getValue()
                + BIGINT.getLong(block0, position0)
                + BIGINT.getLong(block1, position1)
                + BIGINT.getLong(block2, position2)
                + BIGINT.getLong(block3, position3)
                + BIGINT.getLong(block4, position4));
    }

    public static void inputTwoStates(LongState first, LongState second, ValueBlock block, int position)
    {
        long value = BIGINT.getLong(block, position);
        first.setValue(first.getValue() + value);
        second.setValue(second.getValue() + (value * 2));
    }

    public static void inputCompactableTwoStates(TrackingCompactableState first, LongState second, ValueBlock block, int position)
    {
        long value = BIGINT.getLong(block, position);
        first.setValue(first.getValue() + value);
        second.setValue(second.getValue() + (value * 2));
    }

    public static void inputEight(
            LongState state,
            ValueBlock block0,
            int position0,
            ValueBlock block1,
            int position1,
            ValueBlock block2,
            int position2,
            ValueBlock block3,
            int position3,
            ValueBlock block4,
            int position4,
            ValueBlock block5,
            int position5,
            ValueBlock block6,
            int position6,
            ValueBlock block7,
            int position7)
    {
        state.setValue(state.getValue()
                + BIGINT.getLong(block0, position0)
                + BIGINT.getLong(block1, position1)
                + BIGINT.getLong(block2, position2)
                + BIGINT.getLong(block3, position3)
                + BIGINT.getLong(block4, position4)
                + BIGINT.getLong(block5, position5)
                + BIGINT.getLong(block6, position6)
                + BIGINT.getLong(block7, position7));
    }

    public static void combine(LongState state, LongState other)
    {
        state.setValue(state.getValue() + other.getValue());
    }

    public static void combineWithLambda(LongState state, LongState other, LongUnaryOperator lambda)
    {
        combine(state, other);
    }

    public static void combineTwoStates(LongState first, LongState second, LongState otherFirst, LongState otherSecond)
    {
        combine(first, otherFirst);
        combine(second, otherSecond);
    }

    public static void combineCompactableTwoStates(
            TrackingCompactableState first,
            LongState second,
            TrackingCompactableState otherFirst,
            LongState otherSecond)
    {
        first.setValue(first.getValue() + otherFirst.getValue());
        second.setValue(second.getValue() + otherSecond.getValue());
    }

    public static void output(LongState state, BlockBuilder output)
    {
        BIGINT.writeLong(output, state.getValue());
    }

    public static void outputTwoStates(LongState first, LongState second, BlockBuilder output)
    {
        BIGINT.writeLong(output, first.getValue() + second.getValue());
    }

    public static void outputCompactableTwoStates(TrackingCompactableState first, LongState second, BlockBuilder output)
    {
        BIGINT.writeLong(output, first.getValue() + second.getValue());
    }

    private record TestAggregation(BoundSignature signature, AggregationImplementation implementation, FunctionNullability nullability)
    {
        public AccumulatorFactory compile(boolean specializedLoops)
        {
            return generateAccumulatorFactory(signature, implementation, nullability, specializedLoops);
        }

        public Function<List<Supplier<Object>>, WindowAccumulator> compileWindow()
        {
            return AccumulatorCompiler.generateWindowAccumulatorClass(signature, implementation, nullability);
        }
    }

    public interface TrackingCompactableState
            extends AccumulatorState
    {
        long getValue();

        void setValue(long value);
    }

    private static final class SingleTrackingCompactableState
            implements TrackingCompactableState
    {
        private long value;

        @Override
        public long getValue()
        {
            return value;
        }

        @Override
        public void setValue(long value)
        {
            this.value = value;
        }

        @Override
        public long getEstimatedSize()
        {
            return Long.BYTES;
        }

        @Override
        public AccumulatorState copy()
        {
            SingleTrackingCompactableState copy = new SingleTrackingCompactableState();
            copy.value = value;
            return copy;
        }
    }

    private static final class GroupedTrackingCompactableState
            implements TrackingCompactableState, CompactableGroupedState
    {
        private final List<LocalMemoryContext> compactionContexts;
        private long[] values = new long[0];
        private int groupId;

        private GroupedTrackingCompactableState(List<LocalMemoryContext> compactionContexts)
        {
            this.compactionContexts = compactionContexts;
        }

        @Override
        public void setGroupId(int groupId)
        {
            this.groupId = groupId;
        }

        @Override
        public void ensureCapacity(int size)
        {
            if (values.length < size) {
                values = Arrays.copyOf(values, size);
            }
        }

        @Override
        public long getValue()
        {
            return values[groupId];
        }

        @Override
        public void setValue(long value)
        {
            values[groupId] = value;
        }

        @Override
        public long getEstimatedSize()
        {
            return (long) values.length * Long.BYTES;
        }

        @Override
        public void compactIfNecessary(LocalMemoryContext memoryContext)
        {
            compactionContexts.add(memoryContext);
        }
    }

    private static final class TrackingCompactableStateFactory
            implements AccumulatorStateFactory<TrackingCompactableState>
    {
        private final List<LocalMemoryContext> compactionContexts;

        private TrackingCompactableStateFactory(List<LocalMemoryContext> compactionContexts)
        {
            this.compactionContexts = compactionContexts;
        }

        @Override
        public TrackingCompactableState createSingleState()
        {
            return new SingleTrackingCompactableState();
        }

        @Override
        public TrackingCompactableState createGroupedState()
        {
            return new GroupedTrackingCompactableState(compactionContexts);
        }
    }

    private static final class TrackingCompactableStateSerializer
            implements AccumulatorStateSerializer<TrackingCompactableState>
    {
        @Override
        public Type getSerializedType()
        {
            return BIGINT;
        }

        @Override
        public void serialize(TrackingCompactableState state, BlockBuilder out)
        {
            BIGINT.writeLong(out, state.getValue());
        }

        @Override
        public void deserialize(Block block, int index, TrackingCompactableState state)
        {
            state.setValue(BIGINT.getLong(block, index));
        }
    }

    private static final class BlockWindowIndex
            implements InternalWindowIndex
    {
        private final Block block;

        private BlockWindowIndex(Block block)
        {
            this.block = block;
        }

        @Override
        public int size()
        {
            return block.getPositionCount();
        }

        @Override
        public boolean isNull(int channel, int position)
        {
            return block.isNull(position);
        }

        @Override
        public boolean getBoolean(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getLong(int channel, int position)
        {
            return BIGINT.getLong(block, position);
        }

        @Override
        public double getDouble(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slice getSlice(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Block getSingleValueBlock(int channel, int position)
        {
            return block.getSingleValueBlock(position);
        }

        @Override
        public Object getObject(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void appendTo(int channel, int position, BlockBuilder output)
        {
            BIGINT.writeLong(output, BIGINT.getLong(block, position));
        }

        @Override
        public Block getRawBlock(int channel, int position)
        {
            return block;
        }

        @Override
        public int getRawBlockPosition(int position)
        {
            return position;
        }
    }

    private static class TestWindowIndex
            implements InternalWindowIndex
    {
        @Override
        public int size()
        {
            return 10;
        }

        @Override
        public boolean isNull(int channel, int position)
        {
            return false;
        }

        @Override
        public boolean getBoolean(int channel, int position)
        {
            return false;
        }

        @Override
        public long getLong(int channel, int position)
        {
            return 0;
        }

        @Override
        public double getDouble(int channel, int position)
        {
            return 0;
        }

        @Override
        public Slice getSlice(int channel, int position)
        {
            return Slices.EMPTY_SLICE;
        }

        @Override
        public Block getSingleValueBlock(int channel, int position)
        {
            return null;
        }

        @Override
        public Object getObject(int channel, int position)
        {
            return null;
        }

        @Override
        public void appendTo(int channel, int position, BlockBuilder output)
        {
            output.appendNull();
        }

        @Override
        public Block getRawBlock(int channel, int position)
        {
            return new Fixed12Block(1, Optional.empty(), new int[] {0, 0, 0});
        }

        @Override
        public int getRawBlockPosition(int position)
        {
            return 0;
        }
    }
}
