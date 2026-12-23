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
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.operator.aggregation.AggregationLoopBuilder.buildLoop;
import static java.lang.invoke.MethodHandles.lookup;
import static java.lang.invoke.MethodType.methodType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestAggregationLoopBuilder
{
    private static final MethodHandle INPUT_FUNCTION;
    private static final MethodHandle GROUPED_INPUT_FUNCTION;
    private static final MethodHandle ZERO_CHANNEL_INPUT_FUNCTION;
    private static final MethodHandle GROUPED_ZERO_CHANNEL_INPUT_FUNCTION;
    private static final MethodHandle FOUR_CHANNEL_INPUT_FUNCTION;
    private static final Object LAMBDA_A = "lambda a";
    private static final Object LAMBDA_B = 1234L;

    static {
        try {
            INPUT_FUNCTION = lookup().findStatic(
                    TestAggregationLoopBuilder.class,
                    "input",
                    methodType(void.class, InvocationList.class, ValueBlock.class, int.class, ValueBlock.class, int.class, Object.class, Object.class));
            GROUPED_INPUT_FUNCTION = lookup().findStatic(
                    TestAggregationLoopBuilder.class,
                    "groupedInput",
                    methodType(void.class, GroupedInvocationList.class, ValueBlock.class, int.class));
            ZERO_CHANNEL_INPUT_FUNCTION = lookup().findStatic(
                    TestAggregationLoopBuilder.class,
                    "zeroChannelInput",
                    methodType(void.class, AtomicInteger.class));
            GROUPED_ZERO_CHANNEL_INPUT_FUNCTION = lookup().findStatic(
                    TestAggregationLoopBuilder.class,
                    "groupedZeroChannelInput",
                    methodType(void.class, GroupedInvocationList.class));
            FOUR_CHANNEL_INPUT_FUNCTION = lookup().findStatic(
                    TestAggregationLoopBuilder.class,
                    "fourChannelInput",
                    methodType(
                            void.class,
                            List.class,
                            ValueBlock.class,
                            int.class,
                            ValueBlock.class,
                            int.class,
                            ValueBlock.class,
                            int.class,
                            ValueBlock.class,
                            int.class));
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private MethodHandle loop;
    private List<TestParameter> keyBlocks;
    private List<TestParameter> valueBlocks;

    @BeforeAll
    public void setUp()
    {
        loop = buildLoop(INPUT_FUNCTION, 1, 2, false);

        ValueBlock keyBasic = new IntArrayBlock(5, Optional.empty(), new int[] {10, 11, 12, 13, 14});
        ValueBlock keyRleValue = new IntArrayBlock(1, Optional.empty(), new int[] {33});
        ValueBlock keyDictionary = new IntArrayBlock(3, Optional.empty(), new int[] {55, 54, 53});

        keyBlocks = ImmutableList.<TestParameter>builder()
                .add(new TestParameter(keyBasic, keyBasic, new int[] {0, 1, 2, 3, 4}))
                .add(new TestParameter(RunLengthEncodedBlock.create(keyRleValue, 5), keyRleValue, new int[] {0, 0, 0, 0, 0}))
                .add(new TestParameter(DictionaryBlock.create(7, keyDictionary, new int[] {9, 9, 2, 1, 0, 1, 2}).getRegion(2, 5), keyDictionary, new int[] {2, 1, 0, 1, 2}))
                .build();

        ValueBlock valueBasic = new IntArrayBlock(5, Optional.empty(), new int[] {10, 11, 12, 13, 14});
        ValueBlock valueRleValue = new IntArrayBlock(1, Optional.empty(), new int[] {44});
        ValueBlock valueDictionary = new IntArrayBlock(3, Optional.empty(), new int[] {66, 65, 64});

        valueBlocks = ImmutableList.<TestParameter>builder()
                .add(new TestParameter(valueBasic, valueBasic, new int[] {0, 1, 2, 3, 4}))
                .add(new TestParameter(RunLengthEncodedBlock.create(valueRleValue, 5), valueRleValue, new int[] {0, 0, 0, 0, 0}))
                .add(new TestParameter(DictionaryBlock.create(7, valueDictionary, new int[] {9, 9, 0, 1, 2, 1, 0}).getRegion(2, 5), valueDictionary, new int[] {0, 1, 2, 1, 0}))
                .build();
    }

    @Test
    public void testSelectAll()
            throws Throwable
    {
        assertLoop(AggregationMask.createSelectAll(5));
    }

    @Test
    public void testMasked()
            throws Throwable
    {
        assertLoop(AggregationMask.createSelectedPositions(5, new int[] {1, 2, 4}, 3));
    }

    // the loop adds the selected positions of every range, including the empty ones and the whole page
    private void assertLoop(AggregationMask mask)
            throws Throwable
    {
        for (int fromPosition = 0; fromPosition <= mask.getPositionCount(); fromPosition++) {
            for (int toPosition = fromPosition; toPosition <= mask.getPositionCount(); toPosition++) {
                for (TestParameter keyBlock : keyBlocks) {
                    for (TestParameter valueBlock : valueBlocks) {
                        InvocationList invocationList = new InvocationList();
                        loop.invokeExact(mask, fromPosition, toPosition, invocationList, keyBlock.inputBlock(), valueBlock.inputBlock(), LAMBDA_A, LAMBDA_B);
                        assertThat(invocationList.getInvocations()).isEqualTo(buildExpectedInvocation(keyBlock, valueBlock, mask, fromPosition, toPosition).getInvocations());
                    }
                }
            }
        }
    }

    @Test
    public void testGroupedLoop()
            throws Throwable
    {
        MethodHandle groupedLoop = buildLoop(GROUPED_INPUT_FUNCTION, 1, 1, true);
        ValueBlock block = new IntArrayBlock(4, Optional.empty(), new int[] {10, 20, 30, 40});

        GroupedInvocationList selectAllState = new GroupedInvocationList();
        groupedLoop.invokeExact(AggregationMask.createSelectAll(4), 0, 4, new int[] {2, 1, 2, 0}, selectAllState, (Block) block);
        assertThat(selectAllState.groupIds()).containsExactly(2, 1, 2, 0);

        GroupedInvocationList maskedState = new GroupedInvocationList();
        groupedLoop.invokeExact(AggregationMask.createSelectedPositions(4, new int[] {0, 3}, 2), 0, 4, new int[] {2, 1, 2, 0}, maskedState, (Block) block);
        assertThat(maskedState.groupIds()).containsExactly(2, 0);
    }

    @Test
    public void testZeroChannelLoop()
            throws Throwable
    {
        MethodHandle zeroChannelLoop = buildLoop(ZERO_CHANNEL_INPUT_FUNCTION, 1, 0, false);

        AtomicInteger count = new AtomicInteger();
        zeroChannelLoop.invokeExact(AggregationMask.createSelectAll(4), 0, 4, count);
        assertThat(count).hasValue(4);
        zeroChannelLoop.invokeExact(AggregationMask.createSelectedPositions(4, new int[] {1, 3}, 2), 0, 4, count);
        assertThat(count).hasValue(6);
        zeroChannelLoop.invokeExact(AggregationMask.createSelectNone(4), 0, 4, count);
        assertThat(count).hasValue(6);

        MethodHandle groupedZeroChannelLoop = buildLoop(GROUPED_ZERO_CHANNEL_INPUT_FUNCTION, 1, 0, true);
        GroupedInvocationList groupedState = new GroupedInvocationList();
        groupedZeroChannelLoop.invokeExact(AggregationMask.createSelectAll(3), 0, 3, new int[] {5, 2, 5}, groupedState);
        groupedZeroChannelLoop.invokeExact(AggregationMask.createSelectedPositions(3, new int[] {1}, 1), 0, 3, new int[] {5, 2, 5}, groupedState);
        assertThat(groupedState.groupIds()).containsExactly(5, 2, 5, 2);
    }

    @Test
    public void testFourChannelLoop()
            throws Throwable
    {
        MethodHandle fourChannelLoop = buildLoop(FOUR_CHANNEL_INPUT_FUNCTION, 1, 4, false);

        Block channel0 = new IntArrayBlock(4, Optional.empty(), new int[] {1, 2, 3, 4});
        Block channel1 = DictionaryBlock.create(
                4,
                new IntArrayBlock(3, Optional.empty(), new int[] {10, 20, 30}),
                new int[] {2, 0, 1, 2});
        Block channel2 = RunLengthEncodedBlock.create(new IntArrayBlock(1, Optional.empty(), new int[] {100}), 4);
        Block channel3 = new IntArrayBlock(4, Optional.empty(), new int[] {1000, 2000, 3000, 4000});

        List<Integer> allSums = new ArrayList<>();
        fourChannelLoop.invokeExact(AggregationMask.createSelectAll(4), 0, 4, allSums, channel0, channel1, channel2, channel3);
        assertThat(allSums).containsExactly(1131, 2112, 3123, 4134);

        List<Integer> maskedSums = new ArrayList<>();
        fourChannelLoop.invokeExact(AggregationMask.createSelectedPositions(4, new int[] {1, 3}, 2), 0, 4, maskedSums, channel0, channel1, channel2, channel3);
        assertThat(maskedSums).containsExactly(2112, 4134);
    }

    @Test
    public void testUnexpectedBlockType()
    {
        InvocationList invocationList = new InvocationList();
        Block valueBlock = keyBlocks.getFirst().inputBlock();
        assertThatThrownBy(() -> {
            loop.invokeExact(AggregationMask.createSelectAll(5), 0, 5, invocationList, (Block) null, valueBlock, LAMBDA_A, LAMBDA_B);
        })
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Unexpected block type");
    }

    @Test
    public void testInvalidFunctionSignature()
    {
        assertThatThrownBy(() -> buildLoop(GROUPED_INPUT_FUNCTION, -1, 1, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stateCount is negative");
        assertThatThrownBy(() -> buildLoop(GROUPED_INPUT_FUNCTION, 1, -1, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("parameterCount is negative");
        assertThatThrownBy(() -> buildLoop(GROUPED_INPUT_FUNCTION, 1, 2, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Expected function to have at least 5 parameters");
    }

    private static InvocationList buildExpectedInvocation(TestParameter keyBlock, TestParameter valueBlock, AggregationMask mask, int fromPosition, int toPosition)
    {
        InvocationList invocationList = new InvocationList();
        int[] keyPositions = keyBlock.invokedPositions();
        int[] valuePositions = valueBlock.invokedPositions();
        if (mask.isSelectAll()) {
            for (int position = fromPosition; position < toPosition; position++) {
                invocationList.add(keyBlock.invokedBlock(), keyPositions[position], valueBlock.invokedBlock(), valuePositions[position], LAMBDA_A, LAMBDA_B);
            }
        }
        else {
            int[] selectedPositions = mask.getSelectedPositions();
            for (int i = 0; i < mask.getSelectedPositionCount(); i++) {
                int position = selectedPositions[i];
                if (position >= fromPosition && position < toPosition) {
                    invocationList.add(keyBlock.invokedBlock(), keyPositions[position], valueBlock.invokedBlock(), valuePositions[position], LAMBDA_A, LAMBDA_B);
                }
            }
        }
        return invocationList;
    }

    private record TestParameter(Block inputBlock, ValueBlock invokedBlock, int[] invokedPositions) {}

    public static void input(
            @AggregationState InvocationList invocationList,
            @BlockPosition @SqlType("K") ValueBlock keyBlock,
            @BlockIndex int keyPosition,
            @SqlNullable @BlockPosition @SqlType("V") ValueBlock valueBlock,
            @BlockIndex int valuePosition,
            Object lambdaA,
            Object lambdaB)
    {
        invocationList.add(keyBlock, keyPosition, valueBlock, valuePosition, lambdaA, lambdaB);
    }

    public static void groupedInput(
            @AggregationState GroupedInvocationList invocationList,
            @BlockPosition @SqlType("K") ValueBlock block,
            @BlockIndex int position)
    {
        invocationList.addCurrentGroup();
    }

    public static void zeroChannelInput(@AggregationState AtomicInteger count)
    {
        count.incrementAndGet();
    }

    public static void groupedZeroChannelInput(@AggregationState GroupedInvocationList invocationList)
    {
        invocationList.addCurrentGroup();
    }

    public static void fourChannelInput(
            @AggregationState List<Integer> sums,
            @BlockPosition ValueBlock block0,
            @BlockIndex int position0,
            @BlockPosition ValueBlock block1,
            @BlockIndex int position1,
            @BlockPosition ValueBlock block2,
            @BlockIndex int position2,
            @BlockPosition ValueBlock block3,
            @BlockIndex int position3)
    {
        sums.add(
                ((IntArrayBlock) block0).getInt(position0) +
                        ((IntArrayBlock) block1).getInt(position1) +
                        ((IntArrayBlock) block2).getInt(position2) +
                        ((IntArrayBlock) block3).getInt(position3));
    }

    public static class InvocationList
    {
        private final List<Invocation> invocations = new ArrayList<>();

        public void add(ValueBlock keyBlock, int keyPosition, ValueBlock valueBlock, int valuePosition, Object lambdaA, Object lambdaB)
        {
            invocations.add(new Invocation(keyBlock, keyPosition, valueBlock, valuePosition, lambdaA, lambdaB));
        }

        public List<Invocation> getInvocations()
        {
            return ImmutableList.copyOf(invocations);
        }

        public record Invocation(ValueBlock keyBlock, int keyPosition, ValueBlock valueBlock, int valuePosition, Object lambdaA, Object lambdaB) {}
    }

    public static class GroupedInvocationList
            implements GroupedAccumulatorState
    {
        private final List<Integer> groupIds = new ArrayList<>();
        private int groupId;

        public void addCurrentGroup()
        {
            groupIds.add(groupId);
        }

        public List<Integer> groupIds()
        {
            return ImmutableList.copyOf(groupIds);
        }

        @Override
        public void setGroupId(int groupId)
        {
            this.groupId = groupId;
        }

        @Override
        public void ensureCapacity(int size) {}

        @Override
        public long getEstimatedSize()
        {
            return 0;
        }
    }
}
