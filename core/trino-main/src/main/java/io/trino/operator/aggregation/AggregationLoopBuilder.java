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
import io.airlift.classfile.BoundMethodHandle;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.GroupedAccumulatorState;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.cycle;
import static com.google.common.collect.Iterables.limit;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;

final class AggregationLoopBuilder
{
    private AggregationLoopBuilder() {}

    /**
     * Build a loop over the aggregation function. Internally, there are multiple loops generated that are specialized for
     * RLE, Dictionary, and basic blocks, and for masked or unmasked input.
     *
     * <p>The input {@code function} handle is expected to take:
     * {@code (state0..stateN, valueBlock0, position0, ..., valueBlockM, positionM, lambda0..lambdaK) -> void}.
     *
     * <p>The returned method handle takes:
     * {@code (AggregationMask, int fromPosition, int toPosition, [int[] groupIds if grouped], state0..stateN, block0..blockM, lambda0..lambdaK) -> void},
     * and adds the positions the mask selects from {@code fromPosition}, inclusive, to {@code toPosition}, exclusive.
     */
    public static MethodHandle buildLoop(MethodHandle function, int stateCount, int parameterCount, boolean grouped)
    {
        verifyFunctionSignature(function, stateCount, parameterCount);

        ClassDefinition definition = ClassDefinition.define(makeClassDesc("AggregationLoop"))
                .access(PUBLIC, FINAL);
        definition.defaultConstructor().access(PRIVATE);

        AggregationParameters invocationParameters = AggregationParameters.create(function, stateCount, parameterCount, grouped);
        BoundMethodHandle boundFunction = boundMethodHandle(function);

        MethodDefinition invoke = definition.method("invoke", void.class, invocationParameters.allParameters().toArray(Parameter[]::new))
                .access(PUBLIC, STATIC);
        if (parameterCount == 0) {
            emitCoreLoopBody(invoke.body(), boundFunction, ImmutableList.of(), invocationParameters);
        }
        else {
            Function<List<BlockType>, Statement> coreLoopInvocation = blockTypes -> invokeStatic(
                    buildCoreLoop(definition, function, boundFunction, blockTypes, invocationParameters),
                    invocationParameters.allParameters().toArray(BytecodeExpression[]::new));
            invoke.body()
                    .append(buildLoopSelection(
                            coreLoopInvocation,
                            new ArrayDeque<>(parameterCount),
                            new ArrayDeque<>(invocationParameters.blocks())))
                    .ret();
        }

        Class<?> loopClass = defineHiddenClass(definition.build(), Object.class);
        try {
            return MethodHandles.lookup().findStatic(
                    loopClass,
                    "invoke",
                    methodType(void.class, invocationParameters.parameterTypes()));
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static CodeBlock buildLoopSelection(
            Function<List<BlockType>, Statement> coreLoopBuilder,
            ArrayDeque<BlockType> currentTypes,
            ArrayDeque<Parameter> remainingParameters)
    {
        if (remainingParameters.isEmpty()) {
            return block(coreLoopBuilder.apply(ImmutableList.copyOf(currentTypes)));
        }

        Parameter blockParameter = remainingParameters.removeFirst();

        currentTypes.addLast(BlockType.VALUE);
        CodeBlock valueLoop = buildLoopSelection(coreLoopBuilder, currentTypes, remainingParameters);
        currentTypes.removeLast();

        currentTypes.addLast(BlockType.DICTIONARY);
        CodeBlock dictionaryLoop = buildLoopSelection(coreLoopBuilder, currentTypes, remainingParameters);
        currentTypes.removeLast();

        currentTypes.addLast(BlockType.RLE);
        CodeBlock rleLoop = buildLoopSelection(coreLoopBuilder, currentTypes, remainingParameters);
        currentTypes.removeLast();

        Statement blockTypeSelection = IfStatement.builder()
                .condition(blockParameter.instanceOf(ValueBlock.class))
                .then(valueLoop)
                .otherwise(IfStatement.builder()
                        .condition(blockParameter.instanceOf(DictionaryBlock.class))
                        .then(dictionaryLoop)
                        .otherwise(IfStatement.builder()
                                .condition(blockParameter.instanceOf(RunLengthEncodedBlock.class))
                                .then(rleLoop)
                                .otherwise(newInstance(
                                        UnsupportedOperationException.class,
                                        constantString("Unexpected block type")).throwObject())
                                .build())
                        .build())
                .build();

        remainingParameters.addFirst(blockParameter);
        return block(blockTypeSelection);
    }

    private static MethodDefinition buildCoreLoop(
            ClassDefinition definition,
            MethodHandle function,
            BoundMethodHandle boundFunction,
            List<BlockType> blockTypes,
            AggregationParameters invocationParameters)
    {
        StringBuilder methodName = new StringBuilder("invoke_");
        for (BlockType blockType : blockTypes) {
            methodName.append(blockType.name().charAt(0));
        }

        AggregationParameters parameters = AggregationParameters.create(
                function,
                invocationParameters.states().size(),
                invocationParameters.blocks().size(),
                invocationParameters.groupIds().isPresent());
        MethodDefinition method = definition.method(
                        methodName.toString(),
                        void.class,
                        parameters.allParameters().toArray(Parameter[]::new))
                .access(PRIVATE, STATIC);
        emitCoreLoopBody(method.body(), boundFunction, blockTypes, parameters);
        return method;
    }

    private static void emitCoreLoopBody(
            CodeBlock.Builder body,
            BoundMethodHandle boundFunction,
            List<BlockType> blockTypes,
            AggregationParameters parameters)
    {
        Variable position = body.declare(int.class, "position");

        ImmutableList.Builder<BytecodeExpression> aggregationArguments = ImmutableList.builder();
        aggregationArguments.addAll(parameters.states());
        addBlockPositionArguments(body, position, blockTypes, parameters.blocks(), aggregationArguments);
        aggregationArguments.addAll(parameters.lambdas());

        List<BytecodeExpression> arguments = aggregationArguments.build();

        Statement selectAllLoop = ForLoop.builder()
                .initialize(position.set(parameters.fromPosition()))
                .condition(position.lessThan(parameters.toPosition()))
                .update(position.increment())
                .body(buildInvokeFunction(parameters, boundFunction, position, arguments))
                .build();

        Variable index = body.declare(int.class, "index");
        Variable endIndex = body.declare(int.class, "endIndex");
        Variable selectedPositions = body.declare(int[].class, "selectedPositions");
        Statement maskedLoop = ForLoop.builder()
                .initialize(blockBuilder()
                        .append(selectedPositions.set(parameters.mask().invoke("getSelectedPositions", int[].class)))
                        .append(index.set(parameters.mask().invoke("countSelectedPositionsBefore", int.class, parameters.fromPosition())))
                        .append(endIndex.set(parameters.mask().invoke("countSelectedPositionsBefore", int.class, parameters.toPosition())))
                        .build())
                .condition(index.lessThan(endIndex))
                .update(index.increment())
                .body(blockBuilder()
                        .append(position.set(selectedPositions.getElement(index)))
                        .append(buildInvokeFunction(parameters, boundFunction, position, arguments))
                        .build())
                .build();

        body.append(IfStatement.builder()
                        .condition(parameters.mask().invoke("isSelectAll", boolean.class))
                        .then(selectAllLoop)
                        .otherwise(maskedLoop)
                        .build())
                .ret();
    }

    private static CodeBlock buildInvokeFunction(
            AggregationParameters parameters,
            BoundMethodHandle boundFunction,
            Variable position,
            List<BytecodeExpression> arguments)
    {
        CodeBlock.Builder body = blockBuilder();
        if (parameters.groupIds().isPresent()) {
            Variable groupId = body.declare("groupId", parameters.groupIds().orElseThrow().getElement(position));
            for (Parameter stateParameter : parameters.states()) {
                body.append(stateParameter.cast(GroupedAccumulatorState.class).invoke("setGroupId", void.class, groupId));
            }
        }
        return body.append(boundFunction.invoke(arguments.toArray(BytecodeExpression[]::new))).build();
    }

    private static void addBlockPositionArguments(
            CodeBlock.Builder body,
            Variable position,
            List<BlockType> blockTypes,
            List<Parameter> blockParameters,
            ImmutableList.Builder<BytecodeExpression> aggregationArguments)
    {
        for (int i = 0; i < blockTypes.size(); i++) {
            BlockType blockType = blockTypes.get(i);
            switch (blockType) {
                case VALUE -> {
                    aggregationArguments.add(blockParameters.get(i).cast(ValueBlock.class));
                    aggregationArguments.add(position);
                }
                case DICTIONARY -> {
                    Variable dictionaryBlock = body.declare(
                            "dictionaryBlock" + i,
                            blockParameters.get(i).cast(DictionaryBlock.class));
                    Variable valueBlock = body.declare(
                            "valueBlock" + i,
                            dictionaryBlock.invoke("getDictionary", ValueBlock.class));
                    Variable rawIds = body.declare(
                            "rawIds" + i,
                            dictionaryBlock.invoke("getRawIds", int[].class));
                    Variable rawIdsOffset = body.declare(
                            "rawIdsOffset" + i,
                            dictionaryBlock.invoke("getRawIdsOffset", int.class));
                    aggregationArguments.add(valueBlock);
                    aggregationArguments.add(rawIds.getElement(rawIdsOffset.add(position)));
                }
                case RLE -> {
                    Variable valueBlock = body.declare(
                            "valueBlock" + i,
                            blockParameters.get(i).cast(RunLengthEncodedBlock.class).invoke("getValue", ValueBlock.class));
                    aggregationArguments.add(valueBlock);
                    aggregationArguments.add(constantInt(0));
                }
            }
        }
    }

    private static void verifyFunctionSignature(MethodHandle function, int stateCount, int parameterCount)
    {
        checkArgument(stateCount >= 0, "stateCount is negative: %s", stateCount);
        checkArgument(parameterCount >= 0, "parameterCount is negative: %s", parameterCount);
        long minimumParameters = stateCount + (parameterCount * 2L);
        checkArgument(
                function.type().parameterCount() >= minimumParameters,
                "Expected function to have at least %s parameters, but has %s: %s",
                minimumParameters,
                function.type().parameterCount(),
                function.type());

        List<Class<?>> expectedParameterTypes = ImmutableList.<Class<?>>builder()
                .addAll(function.type().parameterList().subList(0, stateCount))
                .addAll(limit(cycle(ValueBlock.class, int.class), parameterCount * 2))
                .addAll(function.type().parameterList().subList(stateCount + (parameterCount * 2), function.type().parameterCount()))
                .build();
        MethodType expectedSignature = methodType(void.class, expectedParameterTypes);
        checkArgument(function.type().equals(expectedSignature), "Expected function signature to be %s, but is %s", expectedSignature, function.type());
    }

    private record AggregationParameters(
            Parameter mask,
            Parameter fromPosition,
            Parameter toPosition,
            Optional<Parameter> groupIds,
            List<Parameter> states,
            List<Parameter> blocks,
            List<Parameter> lambdas,
            List<Class<?>> parameterTypes)
    {
        static AggregationParameters create(MethodHandle function, int stateCount, int parameterCount, boolean grouped)
        {
            Parameter mask = arg("aggregationMask", AggregationMask.class);
            Parameter fromPosition = arg("fromPosition", int.class);
            Parameter toPosition = arg("toPosition", int.class);

            Optional<Parameter> groupIds = Optional.empty();
            if (grouped) {
                groupIds = Optional.of(arg("groupIds", int[].class));
            }

            ImmutableList.Builder<Parameter> states = ImmutableList.builder();
            for (int i = 0; i < stateCount; i++) {
                states.add(arg("state" + i, function.type().parameterType(i)));
            }

            ImmutableList.Builder<Parameter> blocks = ImmutableList.builder();
            for (int i = 0; i < parameterCount; i++) {
                blocks.add(arg("block" + i, Block.class));
            }

            ImmutableList.Builder<Parameter> lambdas = ImmutableList.builder();
            int lambdaFunctionOffset = stateCount + (parameterCount * 2);
            for (int i = 0; i < function.type().parameterCount() - lambdaFunctionOffset; i++) {
                lambdas.add(arg("lambda" + i, function.type().parameterType(lambdaFunctionOffset + i)));
            }

            List<Parameter> stateParameters = states.build();
            List<Parameter> blockParameters = blocks.build();
            List<Parameter> lambdaParameters = lambdas.build();
            List<Class<?>> parameterTypes = ImmutableList.<Class<?>>builder()
                    .add(AggregationMask.class)
                    .add(int.class)
                    .add(int.class)
                    .addAll(grouped ? ImmutableList.of(int[].class) : ImmutableList.of())
                    .addAll(function.type().parameterList().subList(0, stateCount))
                    .addAll(limit(cycle(Block.class), parameterCount))
                    .addAll(function.type().parameterList().subList(lambdaFunctionOffset, function.type().parameterCount()))
                    .build();
            return new AggregationParameters(mask, fromPosition, toPosition, groupIds, stateParameters, blockParameters, lambdaParameters, parameterTypes);
        }

        public List<Parameter> allParameters()
        {
            return ImmutableList.<Parameter>builder()
                    .add(mask)
                    .add(fromPosition)
                    .add(toPosition)
                    .addAll(groupIds.stream().iterator())
                    .addAll(states)
                    .addAll(blocks)
                    .addAll(lambdas)
                    .build();
        }
    }

    private enum BlockType
    {
        VALUE, DICTIONARY, RLE
    }
}
