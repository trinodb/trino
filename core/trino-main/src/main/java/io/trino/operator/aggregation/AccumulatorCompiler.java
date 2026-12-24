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
import com.google.common.collect.ImmutableSet;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.ForLoop;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.airlift.bytecode.expression.BytecodeExpressions;
import io.airlift.slice.Slice;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.UpdateMemory;
import io.trino.operator.aggregation.state.CentralMomentsState;
import io.trino.operator.aggregation.state.CompactableGroupedState;
import io.trino.operator.aggregation.state.CorrelationState;
import io.trino.operator.aggregation.state.CovarianceState;
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongState;
import io.trino.operator.aggregation.state.NullableLongState;
import io.trino.operator.aggregation.state.RegressionState;
import io.trino.operator.aggregation.state.TriStateBooleanState;
import io.trino.operator.aggregation.state.VarianceState;
import io.trino.operator.window.CombinableWindowAccumulator;
import io.trino.operator.window.InternalWindowIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RowValueBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.function.AggregationImplementation;
import io.trino.spi.function.AggregationImplementation.AccumulatorStateDescriptor;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.InOut;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.sql.gen.Binding;
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.gen.CompilerOperations;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantLong;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantString;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantTrue;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeStatic;
import static io.airlift.bytecode.expression.BytecodeExpressions.newInstance;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.aggregation.AggregationLoopBuilder.buildLoop;
import static io.trino.operator.aggregation.AggregationMaskCompiler.generateAggregationMaskBuilder;
import static io.trino.sql.gen.BytecodeUtils.invoke;
import static io.trino.sql.gen.BytecodeUtils.loadConstant;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.makeClassName;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class AccumulatorCompiler
{
    // States of the window accumulators that can be combined. A segment tree keeps many accumulators and combines
    // each of them into others many times, so the size of a state must not grow with the number of rows, and every
    // combine function that uses it must accept an empty other state, leave the other state unchanged, and keep no
    // reference to its mutable objects. A sum that can fail on overflow is not listed, because the sum of a part of
    // the frame could overflow when the sum of the frame in row order does not. Aggregations that round, such as
    // variance, can return a slightly different result when combined, as they already do for partial aggregations.
    private static final Set<Class<? extends AccumulatorState>> COMBINABLE_WINDOW_STATES = ImmutableSet.of(
            CentralMomentsState.class,
            CorrelationState.class,
            CovarianceState.class,
            LongAndDoubleState.class,
            LongDecimalWithOverflowAndLongState.class,
            NullableLongState.class,
            RegressionState.class,
            TriStateBooleanState.class,
            VarianceState.class);

    // InOut is part of the SPI, so only the functions that are known to meet the requirements above are listed
    private static final Set<CatalogSchemaFunctionName> COMBINABLE_IN_OUT_FUNCTIONS = ImmutableSet.of(
            builtinFunctionName("any_value"),
            builtinFunctionName("max"),
            builtinFunctionName("max_by"),
            builtinFunctionName("min"),
            builtinFunctionName("min_by"));

    private AccumulatorCompiler() {}

    public static AccumulatorFactory generateAccumulatorFactory(
            BoundSignature boundSignature,
            AggregationImplementation implementation,
            FunctionNullability functionNullability,
            boolean specializedLoops)
    {
        // change types used in Aggregation methods to types used in the core Trino engine to simplify code generation
        implementation = normalizeAggregationMethods(implementation);

        List<Boolean> argumentNullable = functionNullability.getArgumentNullable()
                .subList(0, functionNullability.getArgumentNullable().size() - implementation.getLambdaInterfaces().size());

        Constructor<? extends GroupedAccumulator> groupedAccumulatorConstructor = generateAccumulatorClass(
                boundSignature,
                GroupedAccumulator.class,
                implementation,
                argumentNullable,
                specializedLoops);

        Constructor<? extends Accumulator> accumulatorConstructor = generateAccumulatorClass(
                boundSignature,
                Accumulator.class,
                implementation,
                argumentNullable,
                specializedLoops);

        List<Integer> nonNullArguments = new ArrayList<>();
        for (int argumentIndex = 0; argumentIndex < argumentNullable.size(); argumentIndex++) {
            if (!argumentNullable.get(argumentIndex)) {
                nonNullArguments.add(argumentIndex);
            }
        }
        Constructor<? extends AggregationMaskBuilder> maskBuilderConstructor = generateAggregationMaskBuilder(nonNullArguments.stream().mapToInt(Integer::intValue).toArray());

        return new CompiledAccumulatorFactory(
                accumulatorConstructor,
                groupedAccumulatorConstructor,
                implementation.getLambdaInterfaces(),
                maskBuilderConstructor);
    }

    private static <T> Constructor<? extends T> generateAccumulatorClass(
            BoundSignature boundSignature,
            Class<T> accumulatorInterface,
            AggregationImplementation implementation,
            List<Boolean> argumentNullable,
            boolean specializedLoops)
    {
        boolean grouped = accumulatorInterface == GroupedAccumulator.class;

        ClassDefinition definition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName(boundSignature.getName().functionName() + accumulatorInterface.getSimpleName()),
                type(Object.class),
                type(accumulatorInterface));

        CallSiteBinder callSiteBinder = new CallSiteBinder();

        List<AccumulatorStateDescriptor<?>> stateDescriptors = implementation.getAccumulatorStateDescriptors();
        List<StateFieldAndDescriptor> stateFieldAndDescriptors = new ArrayList<>();
        for (int i = 0; i < stateDescriptors.size(); i++) {
            stateFieldAndDescriptors.add(new StateFieldAndDescriptor(
                    stateDescriptors.get(i),
                    definition.declareField(a(PRIVATE, FINAL), "state_" + i, grouped ? GroupedAccumulatorState.class : AccumulatorState.class)));
        }
        List<FieldDefinition> stateFields = stateFieldAndDescriptors.stream()
                .map(StateFieldAndDescriptor::stateField)
                .collect(toImmutableList());

        int lambdaCount = implementation.getLambdaInterfaces().size();
        List<FieldDefinition> lambdaProviderFields = new ArrayList<>(lambdaCount);
        for (int i = 0; i < lambdaCount; i++) {
            lambdaProviderFields.add(definition.declareField(a(PRIVATE, FINAL), "lambdaProvider_" + i, Supplier.class));
        }

        // Generate constructors
        generateConstructor(
                definition,
                stateFieldAndDescriptors,
                lambdaProviderFields,
                callSiteBinder,
                grouped);
        generateCopyConstructor(
                definition,
                stateFieldAndDescriptors,
                lambdaProviderFields);

        // Generate methods
        generateCopy(definition, Accumulator.class);

        generateAddInput(
                definition,
                specializedLoops,
                stateFields,
                argumentNullable,
                lambdaProviderFields,
                implementation.getInputFunction(),
                callSiteBinder,
                grouped);
        generateGetEstimatedSize(definition, stateFields);

        if (grouped) {
            generateSetGroupCount(definition, stateFields);
            generateCompactIfNecessary(definition, stateFields);
        }

        generateAddIntermediateAsCombine(
                definition,
                stateFieldAndDescriptors,
                lambdaProviderFields,
                implementation.getCombineFunction(),
                callSiteBinder,
                grouped);

        if (grouped) {
            generateGroupedEvaluateIntermediate(definition, stateFieldAndDescriptors, callSiteBinder, true);
        }
        else {
            generateEvaluateIntermediate(definition, stateFieldAndDescriptors, callSiteBinder, true);
        }

        if (grouped) {
            generateGroupedEvaluateFinal(definition, stateFields, implementation.getOutputFunction(), callSiteBinder);
        }
        else {
            generateEvaluateFinal(definition, "evaluateFinal", stateFields, implementation.getOutputFunction(), callSiteBinder);
        }

        if (grouped) {
            generatePrepareFinal(definition);
        }
        else {
            generateNonGroupedPrepareFinal(definition);
        }

        Class<? extends T> accumulatorClass = defineHiddenClass(definition, accumulatorInterface, callSiteBinder.getClassData());
        try {
            return accumulatorClass.getConstructor(List.class);
        }
        catch (NoSuchMethodException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * @return a factory for window accumulators with provided lambda parameter providers
     */
    public static Function<List<Supplier<Object>>, WindowAccumulator> generateWindowAccumulatorClass(
            BoundSignature boundSignature,
            AggregationImplementation implementation,
            FunctionNullability functionNullability)
    {
        var windowAccumulator = implementation.getWindowAccumulator();
        if (windowAccumulator.isPresent()) {
            return createWindowAccumulatorFactory(windowAccumulator.get());
        }

        // change types used in Aggregation methods to types used in the core Trino engine to simplify code generation
        implementation = normalizeAggregationMethods(implementation);

        List<Boolean> argumentNullable = functionNullability.getArgumentNullable()
                .subList(0, functionNullability.getArgumentNullable().size() - implementation.getLambdaInterfaces().size());

        boolean combinable = isCombinable(boundSignature, implementation);

        ClassDefinition definition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName(boundSignature.getName().functionName() + WindowAccumulator.class.getSimpleName()),
                type(Object.class),
                type(combinable ? CombinableWindowAccumulator.class : WindowAccumulator.class));

        CallSiteBinder callSiteBinder = new CallSiteBinder();

        List<AccumulatorStateDescriptor<?>> stateDescriptors = implementation.getAccumulatorStateDescriptors();
        List<StateFieldAndDescriptor> stateFieldAndDescriptors = new ArrayList<>();
        for (int i = 0; i < stateDescriptors.size(); i++) {
            stateFieldAndDescriptors.add(new StateFieldAndDescriptor(
                    stateDescriptors.get(i),
                    definition.declareField(a(PRIVATE, FINAL), "state_" + i, AccumulatorState.class)));
        }
        List<FieldDefinition> stateFields = stateFieldAndDescriptors.stream()
                .map(StateFieldAndDescriptor::stateField)
                .collect(toImmutableList());

        int lambdaCount = implementation.getLambdaInterfaces().size();
        List<FieldDefinition> lambdaProviderFields = new ArrayList<>(lambdaCount);
        for (int i = 0; i < lambdaCount; i++) {
            lambdaProviderFields.add(definition.declareField(a(PRIVATE, FINAL), "lambdaProvider_" + i, Supplier.class));
        }

        // Generate constructor
        generateWindowAccumulatorConstructor(
                definition,
                stateFieldAndDescriptors,
                lambdaProviderFields,
                callSiteBinder);
        generateCopyConstructor(
                definition,
                stateFieldAndDescriptors,
                lambdaProviderFields);

        // Generate methods
        generateCopy(definition, WindowAccumulator.class);
        generateAddInputWindowIndex(
                definition,
                stateFields,
                argumentNullable,
                lambdaProviderFields,
                implementation.getInputFunction(),
                callSiteBinder);

        if (combinable) {
            generateWindowCombine(
                    definition,
                    stateFields,
                    lambdaProviderFields,
                    implementation.getCombineFunction().orElseThrow(),
                    callSiteBinder);
        }

        generateEvaluateFinal(definition, "output", stateFields, implementation.getOutputFunction(), callSiteBinder);
        generateGetEstimatedSize(definition, stateFields);

        Class<? extends WindowAccumulator> windowAccumulatorClass = defineHiddenClass(definition, WindowAccumulator.class, callSiteBinder.getClassData());
        return createWindowAccumulatorFactory(windowAccumulatorClass);
    }

    private static boolean isCombinable(BoundSignature boundSignature, AggregationImplementation implementation)
    {
        // TODO: let each aggregation function declare this, instead of inferring it from states that several functions share
        List<AccumulatorStateDescriptor<?>> stateDescriptors = implementation.getAccumulatorStateDescriptors();
        if (implementation.getCombineFunction().isEmpty() || stateDescriptors.isEmpty()) {
            return false;
        }
        return stateDescriptors.stream().allMatch(descriptor -> {
            if (descriptor.getStateInterface() == InOut.class) {
                return COMBINABLE_IN_OUT_FUNCTIONS.contains(boundSignature.getName()) && !isDeserializedValue(descriptor.getSerializer().getSerializedType());
            }
            return COMBINABLE_WINDOW_STATES.contains(descriptor.getStateInterface());
        });
    }

    // Values such as digests and geometries are deserialized into objects that can be large, and a segment tree would
    // keep many of them. Other values are small, or refer to the memory of the input, as Slice and TrinoNumber do.
    private static boolean isDeserializedValue(Type type)
    {
        return type.getValueBlockType() == VariableWidthBlock.class && type.getJavaType() != Slice.class && type.getJavaType() != TrinoNumber.class;
    }

    /**
     * @return a factory for window accumulators with provided lambda parameter providers
     */
    private static Function<List<Supplier<Object>>, WindowAccumulator> createWindowAccumulatorFactory(Class<? extends WindowAccumulator> windowAccumulator)
    {
        try {
            var constructor = windowAccumulator.getConstructor(List.class);
            return lambdaProviders -> {
                try {
                    return constructor.newInstance(lambdaProviders);
                }
                catch (ReflectiveOperationException e) {
                    throw new RuntimeException(e);
                }
            };
        }
        catch (ReflectiveOperationException _) {
        }

        try {
            var constructor = windowAccumulator.getConstructor();
            return _ -> {
                try {
                    return constructor.newInstance();
                }
                catch (ReflectiveOperationException e) {
                    throw new RuntimeException(e);
                }
            };
        }
        catch (ReflectiveOperationException _) {
        }
        throw new RuntimeException(format("Window accumulator class %s does not have a constructor with a single List argument or a no-argument constructor", windowAccumulator.getName()));
    }

    private static void generateWindowAccumulatorConstructor(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> stateFieldAndDescriptors,
            List<FieldDefinition> lambdaProviderFields,
            CallSiteBinder callSiteBinder)
    {
        Parameter lambdaProviders = arg("lambdaProviders", type(List.class, Supplier.class));
        MethodDefinition method = definition.declareConstructor(
                a(PUBLIC),
                lambdaProviders);

        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class);
        initializeStateFields(method, stateFieldAndDescriptors, callSiteBinder, false);
        initializeLambdaProviderFields(method, lambdaProviderFields, lambdaProviders);
        body.ret();
    }

    private static void generateGetEstimatedSize(ClassDefinition definition, List<FieldDefinition> stateFields)
    {
        MethodDefinition method = definition.declareMethod(a(PUBLIC), "getEstimatedSize", type(long.class));
        Variable estimatedSize = method.getScope().declareVariable(long.class, "estimatedSize");
        method.getBody().append(estimatedSize.set(constantLong(0L)));

        for (FieldDefinition stateField : stateFields) {
            method.getBody()
                    .append(estimatedSize.set(
                            BytecodeExpressions.add(
                                    estimatedSize,
                                    method.getThis().getField(stateField).invoke("getEstimatedSize", long.class))));
        }
        method.getBody().append(estimatedSize.ret());
    }

    private static void generateCompactIfNecessary(ClassDefinition definition, List<FieldDefinition> stateFields)
    {
        Parameter memoryContext = arg("memoryContext", LocalMemoryContext.class);
        MethodDefinition method = definition.declareMethod(a(PUBLIC), "compactIfNecessary", type(void.class), memoryContext);
        for (FieldDefinition field : stateFields) {
            method.getBody().append(invokeStatic(AccumulatorCompiler.class, "compactIfNecessary", void.class, method.getThis().getField(field), memoryContext));
        }
        method.getBody().ret();
    }

    @UsedByGeneratedCode
    public static void compactIfNecessary(GroupedAccumulatorState state, LocalMemoryContext memoryContext)
    {
        if (state instanceof CompactableGroupedState groupedState) {
            groupedState.compactIfNecessary(memoryContext);
        }
    }

    private static void generateSetGroupCount(ClassDefinition definition, List<FieldDefinition> stateFields)
    {
        Parameter groupCount = arg("groupCount", int.class);

        MethodDefinition method = definition.declareMethod(a(PUBLIC), "setGroupCount", type(void.class), groupCount);
        BytecodeBlock body = method.getBody();
        for (FieldDefinition stateField : stateFields) {
            BytecodeExpression state = method.getScope().getThis().getField(stateField);
            body.append(state.invoke("ensureCapacity", void.class, groupCount));
        }
        body.ret();
    }

    private static void generateAddInput(
            ClassDefinition definition,
            boolean specializedLoops,
            List<FieldDefinition> stateField,
            List<Boolean> argumentNullable,
            List<FieldDefinition> lambdaProviderFields,
            MethodHandle inputFunction,
            CallSiteBinder callSiteBinder,
            boolean grouped)
    {
        ImmutableList.Builder<Parameter> parameters = ImmutableList.builder();
        if (grouped) {
            parameters.add(arg("groupIds", int[].class));
        }
        Parameter arguments = arg("arguments", Page.class);
        parameters.add(arguments);
        Parameter mask = arg("mask", AggregationMask.class);
        parameters.add(mask);

        MethodDefinition method = definition.declareMethod(a(PUBLIC), "addInput", type(void.class), parameters.build());
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();

        List<Variable> parameterVariables = new ArrayList<>();
        for (int i = 0; i < argumentNullable.size(); i++) {
            parameterVariables.add(scope.declareVariable(Block.class, "block" + i));
        }

        // Get all parameter blocks
        for (int i = 0; i < parameterVariables.size(); i++) {
            if (isClassDumpEnabled()) {
                body.comment("%s = arguments.getBlock(%d);", parameterVariables.get(i).getName(), i);
            }
            body.append(parameterVariables.get(i).set(arguments.invoke("getBlock", Block.class, constantInt(i))));
        }

        BytecodeBlock block = generateInputForLoop(
                specializedLoops,
                stateField,
                inputFunction,
                scope,
                parameterVariables,
                lambdaProviderFields,
                mask,
                callSiteBinder,
                grouped);

        body.append(block);
        body.ret();
    }

    private static void generateAddInputWindowIndex(
            ClassDefinition definition,
            List<FieldDefinition> stateField,
            List<Boolean> argumentNullable,
            List<FieldDefinition> lambdaProviderFields,
            MethodHandle inputFunction,
            CallSiteBinder callSiteBinder)
    {
        // TODO: implement masking based on maskChannel field once Window Functions support DISTINCT arguments to the functions.

        Parameter index = arg("index", WindowIndex.class);
        Parameter startPosition = arg("startPosition", int.class);
        Parameter endPosition = arg("endPosition", int.class);

        MethodDefinition method = definition.declareMethod(
                a(PUBLIC),
                "addInput",
                type(void.class),
                ImmutableList.of(index, startPosition, endPosition));
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();

        Variable position = scope.declareVariable(int.class, "position");

        // input parameters
        Variable inputBlockPosition = scope.declareVariable(int.class, "inputBlockPosition");
        List<Variable> inputBlockVariables = new ArrayList<>();
        for (int i = 0; i < argumentNullable.size(); i++) {
            inputBlockVariables.add(scope.declareVariable(Block.class, "inputBlock" + i));
        }

        Binding binding = callSiteBinder.bind(inputFunction);
        BytecodeBlock invokeInputFunction = new BytecodeBlock();
        // WindowIndex is built on PagesIndex, which simply wraps Blocks
        // and currently does not understand ValueBlocks.
        // Until PagesIndex is updated to understand ValueBlocks, the
        // input function parameters must be directly unwrapped to ValueBlocks.
        invokeInputFunction.append(inputBlockPosition.set(index.cast(InternalWindowIndex.class).invoke("getRawBlockPosition", int.class, position)));
        for (int i = 0; i < inputBlockVariables.size(); i++) {
            invokeInputFunction.append(inputBlockVariables.get(i).set(index.cast(InternalWindowIndex.class).invoke("getRawBlock", Block.class, constantInt(i), position)));
        }
        invokeInputFunction.append(invoke(
                binding,
                "addInput",
                getInvokeFunctionOnWindowIndexParameters(
                        scope.getThis(),
                        stateField,
                        inputBlockPosition,
                        inputBlockVariables,
                        lambdaProviderFields)));

        body.append(new ForLoop()
                        .initialize(position.set(startPosition))
                        .condition(BytecodeExpressions.lessThanOrEqual(position, endPosition))
                        .update(position.increment())
                        .body(new IfStatement()
                                .condition(anyParametersAreNull(argumentNullable, index, position))
                                .ifFalse(invokeInputFunction)))
                .ret();
    }

    private static void generateWindowCombine(
            ClassDefinition definition,
            List<FieldDefinition> stateFields,
            List<FieldDefinition> lambdaProviderFields,
            MethodHandle combineFunction,
            CallSiteBinder callSiteBinder)
    {
        Parameter otherArgument = arg("other", CombinableWindowAccumulator.class);
        MethodDefinition method = definition.declareMethod(a(PUBLIC), "combine", type(void.class), otherArgument);
        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        Variable other = method.getScope().declareVariable(definition.getType(), "typedOther");
        body.append(other.set(otherArgument.cast(definition.getType())));

        body.comment("combine(state_0, state_1, ... other.state_0, other.state_1, ... lambda_0, lambda_1, ...)");
        List<BytecodeExpression> combineArguments = new ArrayList<>();
        for (FieldDefinition stateField : stateFields) {
            combineArguments.add(thisVariable.getField(stateField));
        }
        for (FieldDefinition stateField : stateFields) {
            combineArguments.add(other.getField(stateField));
        }
        for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
            combineArguments.add(thisVariable.getField(lambdaProviderField)
                    .invoke("get", Object.class));
        }
        body.append(invoke(callSiteBinder.bind(combineFunction), "combine", combineArguments))
                .ret();
    }

    private static BytecodeExpression anyParametersAreNull(
            List<Boolean> argumentNullable,
            Variable index,
            Variable position)
    {
        BytecodeExpression isNull = constantFalse();
        for (int inputChannel = 0; inputChannel < argumentNullable.size(); inputChannel++) {
            if (!argumentNullable.get(inputChannel)) {
                isNull = BytecodeExpressions.or(isNull, index.invoke("isNull", boolean.class, constantInt(inputChannel), position));
            }
        }

        return isNull;
    }

    private static List<BytecodeExpression> getInvokeFunctionOnWindowIndexParameters(
            Variable thisVariable,
            List<FieldDefinition> stateField,
            Variable inputBlockPosition,
            List<Variable> inputBlockVariables,
            List<FieldDefinition> lambdaProviderFields)
    {
        List<BytecodeExpression> expressions = new ArrayList<>();

        // state parameters
        for (FieldDefinition field : stateField) {
            expressions.add(thisVariable.getField(field));
        }

        // input parameters
        for (Variable blockVariable : inputBlockVariables) {
            expressions.add(blockVariable.invoke("getUnderlyingValueBlock", ValueBlock.class));
            expressions.add(blockVariable.invoke("getUnderlyingValuePosition", int.class, inputBlockPosition));
        }

        // lambda parameters
        for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
            expressions.add(thisVariable.getField(lambdaProviderField)
                    .invoke("get", Object.class));
        }

        return expressions;
    }

    private static BytecodeBlock generateInputForLoop(
            boolean specializedLoops,
            List<FieldDefinition> stateField,
            MethodHandle inputFunction,
            Scope scope,
            List<Variable> parameterVariables,
            List<FieldDefinition> lambdaProviderFields,
            Variable mask,
            CallSiteBinder callSiteBinder,
            boolean grouped)
    {
        if (specializedLoops) {
            BytecodeBlock newBlock = new BytecodeBlock();
            Variable thisVariable = scope.getThis();

            MethodHandle mainLoop = buildLoop(inputFunction, stateField.size(), parameterVariables.size(), grouped);

            ImmutableList.Builder<BytecodeExpression> parameters = ImmutableList.builder();
            parameters.add(mask);
            if (grouped) {
                parameters.add(scope.getVariable("groupIds"));
            }
            for (FieldDefinition fieldDefinition : stateField) {
                parameters.add(thisVariable.getField(fieldDefinition));
            }
            parameters.addAll(parameterVariables);
            for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
                parameters.add(scope.getThis().getField(lambdaProviderField)
                        .invoke("get", Object.class));
            }

            newBlock.append(invoke(callSiteBinder.bind(mainLoop), "mainLoop", parameters.build()));
            return newBlock;
        }

        // For-loop over rows
        Variable positionVariable = scope.declareVariable(int.class, "position");
        Variable rowsVariable = scope.declareVariable(int.class, "rows");
        Variable selectedPositionsArrayVariable = scope.declareVariable(int[].class, "selectedPositionsArray");
        Variable selectedPositionVariable = scope.declareVariable(int.class, "selectedPosition");

        BytecodeBlock block = new BytecodeBlock()
                .initializeVariable(rowsVariable)
                .initializeVariable(selectedPositionVariable)
                .initializeVariable(positionVariable);

        ForLoop selectAllLoop = new ForLoop()
                .initialize(new BytecodeBlock()
                        .append(rowsVariable.set(mask.invoke("getPositionCount", int.class)))
                        .append(positionVariable.set(constantInt(0))))
                .condition(BytecodeExpressions.lessThan(positionVariable, rowsVariable))
                .update(new BytecodeBlock().incrementVariable(positionVariable, (byte) 1))
                .body(generateInvokeInputFunction(
                        scope,
                        stateField,
                        positionVariable,
                        parameterVariables,
                        lambdaProviderFields,
                        inputFunction,
                        callSiteBinder,
                        grouped));

        ForLoop selectedPositionsLoop = new ForLoop()
                .initialize(new BytecodeBlock()
                        .append(rowsVariable.set(mask.invoke("getSelectedPositionCount", int.class)))
                        .append(selectedPositionsArrayVariable.set(mask.invoke("getSelectedPositions", int[].class)))
                        .append(positionVariable.set(constantInt(0))))
                .condition(BytecodeExpressions.lessThan(positionVariable, rowsVariable))
                .update(new BytecodeBlock().incrementVariable(positionVariable, (byte) 1))
                .body(new BytecodeBlock()
                        .append(selectedPositionVariable.set(selectedPositionsArrayVariable.getElement(positionVariable)))
                        .append(generateInvokeInputFunction(
                                scope,
                                stateField,
                                selectedPositionVariable,
                                parameterVariables,
                                lambdaProviderFields,
                                inputFunction,
                                callSiteBinder,
                                grouped)));

        block.append(new IfStatement()
                .condition(mask.invoke("isSelectAll", boolean.class))
                .ifTrue(selectAllLoop)
                .ifFalse(selectedPositionsLoop));

        return block;
    }

    private static BytecodeBlock generateInvokeInputFunction(
            Scope scope,
            List<FieldDefinition> stateField,
            Variable position,
            List<Variable> parameterVariables,
            List<FieldDefinition> lambdaProviderFields,
            MethodHandle inputFunction,
            CallSiteBinder callSiteBinder,
            boolean grouped)
    {
        BytecodeBlock block = new BytecodeBlock();

        if (grouped) {
            generateSetGroupIdFromGroupIds(scope, stateField, block, position);
        }

        block.comment("Call input function with unpacked Block arguments");

        List<BytecodeExpression> parameters = new ArrayList<>();

        // state parameters
        for (FieldDefinition field : stateField) {
            parameters.add(scope.getThis().getField(field));
        }

        // input parameters
        for (Variable variable : parameterVariables) {
            parameters.add(variable.invoke("getUnderlyingValueBlock", ValueBlock.class));
            parameters.add(variable.invoke("getUnderlyingValuePosition", int.class, position));
        }

        // lambda parameters
        for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
            parameters.add(scope.getThis().getField(lambdaProviderField)
                    .invoke("get", Object.class));
        }

        block.append(invoke(callSiteBinder.bind(inputFunction), "input", parameters));
        return block;
    }

    private static void generateAddIntermediateAsCombine(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> stateFieldAndDescriptors,
            List<FieldDefinition> lambdaProviderFields,
            Optional<MethodHandle> combineFunction,
            CallSiteBinder callSiteBinder,
            boolean grouped)
    {
        MethodDefinition method = declareAddIntermediate(definition, grouped);
        if (combineFunction.isEmpty()) {
            method.getBody()
                    .append(newInstance(UnsupportedOperationException.class, constantString("Aggregation is not decomposable")))
                    .throwObject();
            return;
        }
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        int stateCount = stateFieldAndDescriptors.size();
        List<Variable> scratchStates = new ArrayList<>();
        for (int i = 0; i < stateCount; i++) {
            Class<?> scratchStateClass = AccumulatorState.class;
            scratchStates.add(scope.declareVariable(scratchStateClass, "scratchState_" + i));
        }

        List<Variable> block;
        if (stateCount == 1) {
            block = ImmutableList.of(scope.getVariable("block"));
        }
        else {
            Variable fields = scope.declareVariable("fields", body, invokeStatic(RowBlock.class, "getRowFieldsFromBlock", List.class, scope.getVariable("block")));

            block = new ArrayList<>();
            for (int i = 0; i < stateCount; i++) {
                block.add(scope.declareVariable("columnBlock_" + i, body, fields.invoke("get", Object.class, constantInt(i)).cast(Block.class)));
            }
        }

        Variable position = scope.declareVariable(int.class, "position");
        for (int i = 0; i < stateCount; i++) {
            AccumulatorStateDescriptor<?> stateDescriptor = stateFieldAndDescriptors.get(i).descriptor();
            if (isClassDumpEnabled()) {
                body.comment(format("scratchState_%s = stateFactory_%s.createSingleState();", i, i));
            }
            body.append(loadConstant(callSiteBinder, stateDescriptor.getFactory(), AccumulatorStateFactory.class))
                    .invokeInterface(AccumulatorStateFactory.class, "createSingleState", AccumulatorState.class)
                    .checkCast(scratchStates.get(i).getType())
                    .putVariable(scratchStates.get(i));
        }

        List<FieldDefinition> stateFields = stateFieldAndDescriptors.stream()
                .map(StateFieldAndDescriptor::stateField)
                .collect(toImmutableList());

        BytecodeBlock loopBody = new BytecodeBlock();

        loopBody.comment("combine(state_0, state_1, ... scratchState_0, scratchState_1, ... lambda_0, lambda_1, ...)");
        if (grouped) {
            Variable groupIds = scope.getVariable("groupIds");
            for (FieldDefinition stateField : stateFields) {
                loopBody.append(thisVariable.getField(stateField).invoke("setGroupId", void.class, groupIds.getElement(position)));
            }
        }
        for (int i = 0; i < stateCount; i++) {
            BytecodeExpression stateSerializer = loadConstant(callSiteBinder, stateFieldAndDescriptors.get(i).descriptor().getSerializer(), AccumulatorStateSerializer.class);
            loopBody.append(stateSerializer.invoke("deserialize", void.class, block.get(i), position, scratchStates.get(i).cast(AccumulatorState.class)));
        }
        List<BytecodeExpression> combineArguments = new ArrayList<>();
        for (FieldDefinition stateField : stateFields) {
            combineArguments.add(thisVariable.getField(stateField));
        }
        for (int i = 0; i < stateCount; i++) {
            combineArguments.add(scratchStates.get(i));
        }
        for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
            combineArguments.add(scope.getThis().getField(lambdaProviderField)
                    .invoke("get", Object.class));
        }
        loopBody.append(invoke(callSiteBinder.bind(combineFunction.get()), "combine", combineArguments));

        body.append(generateBlockNonNullPositionForLoop(scope, position, loopBody))
                .ret();
    }

    private static void generateSetGroupIdFromGroupIds(Scope scope, List<FieldDefinition> stateFields, BytecodeBlock block, Variable position)
    {
        Variable groupIds = scope.getVariable("groupIds");
        for (FieldDefinition stateField : stateFields) {
            BytecodeExpression state = scope.getThis().getField(stateField);
            block.append(state.invoke("setGroupId", void.class, groupIds.getElement(position)));
        }
    }

    private static MethodDefinition declareAddIntermediate(ClassDefinition definition, boolean grouped)
    {
        ImmutableList.Builder<Parameter> parameters = ImmutableList.builder();
        if (grouped) {
            parameters.add(arg("groupIds", int[].class));
        }
        parameters.add(arg("block", Block.class));

        return definition.declareMethod(
                a(PUBLIC),
                "addIntermediate",
                type(void.class),
                parameters.build());
    }

    // Generates a for-loop with a local variable named "position" defined, with the current position in the block,
    // loopBody will only be executed for non-null positions in the Block
    private static BytecodeBlock generateBlockNonNullPositionForLoop(Scope scope, Variable positionVariable, BytecodeBlock loopBody)
    {
        Variable rowsVariable = scope.declareVariable(int.class, "rows");
        Variable blockVariable = scope.getVariable("block");

        BytecodeBlock block = new BytecodeBlock()
                .append(blockVariable)
                .invokeInterface(Block.class, "getPositionCount", int.class)
                .putVariable(rowsVariable);

        IfStatement ifStatement = new IfStatement("if(!block.isNull(position))")
                .condition(new BytecodeBlock()
                        .append(blockVariable)
                        .append(positionVariable)
                        .invokeInterface(Block.class, "isNull", boolean.class, int.class))
                .ifFalse(loopBody);

        block.append(new ForLoop()
                .initialize(positionVariable.set(constantInt(0)))
                .condition(new BytecodeBlock()
                        .append(positionVariable)
                        .append(rowsVariable)
                        .invokeStatic(CompilerOperations.class, "lessThan", boolean.class, int.class, int.class))
                .update(new BytecodeBlock().incrementVariable(positionVariable, (byte) 1))
                .body(ifStatement));

        return block;
    }

    private static void generateGroupedEvaluateIntermediate(ClassDefinition definition, List<StateFieldAndDescriptor> stateFieldAndDescriptors, CallSiteBinder callSiteBinder, boolean decomposable)
    {
        Parameter groupId = arg("groupId", int.class);
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.declareMethod(a(PUBLIC), "evaluateIntermediate", type(void.class), groupId, out);

        if (!decomposable) {
            method.getBody()
                    .append(newInstance(UnsupportedOperationException.class, constantString("Aggregation is not decomposable")))
                    .throwObject();
            return;
        }

        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        if (stateFieldAndDescriptors.size() == 1) {
            BytecodeExpression stateSerializer = loadConstant(callSiteBinder, getOnlyElement(stateFieldAndDescriptors).descriptor().getSerializer(), AccumulatorStateSerializer.class);
            BytecodeExpression state = thisVariable.getField(getOnlyElement(stateFieldAndDescriptors).stateField());

            body.append(state.invoke("setGroupId", void.class, groupId))
                    .append(stateSerializer.invoke("serialize", void.class, state.cast(AccumulatorState.class), out))
                    .ret();
        }
        else {
            for (StateFieldAndDescriptor stateFieldAndDescriptor : stateFieldAndDescriptors) {
                BytecodeExpression state = thisVariable.getField(stateFieldAndDescriptor.stateField());
                body.append(state.invoke("setGroupId", void.class, groupId));
            }

            generateSerializeState(definition, stateFieldAndDescriptors, callSiteBinder, out, thisVariable, body);
            body.ret();
        }
    }

    private static void generateEvaluateIntermediate(ClassDefinition definition, List<StateFieldAndDescriptor> stateFieldAndDescriptors, CallSiteBinder callSiteBinder, boolean decomposable)
    {
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.declareMethod(
                a(PUBLIC),
                "evaluateIntermediate",
                type(void.class),
                out);

        if (!decomposable) {
            method.getBody()
                    .append(newInstance(UnsupportedOperationException.class, constantString("Aggregation is not decomposable")))
                    .throwObject();
            return;
        }

        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        if (stateFieldAndDescriptors.size() == 1) {
            BytecodeExpression stateSerializer = loadConstant(callSiteBinder, getOnlyElement(stateFieldAndDescriptors).descriptor().getSerializer(), AccumulatorStateSerializer.class);
            BytecodeExpression state = thisVariable.getField(getOnlyElement(stateFieldAndDescriptors).stateField());

            body.append(stateSerializer.invoke("serialize", void.class, state.cast(AccumulatorState.class), out))
                    .ret();
        }
        else {
            generateSerializeState(definition, stateFieldAndDescriptors, callSiteBinder, out, thisVariable, body);
            body.ret();
        }
    }

    private static void generateSerializeState(ClassDefinition definition, List<StateFieldAndDescriptor> stateFieldAndDescriptors, CallSiteBinder callSiteBinder, Parameter out, Variable thisVariable, BytecodeBlock body)
    {
        MethodDefinition serializeState = generateSerializeStateMethod(definition, stateFieldAndDescriptors, callSiteBinder);

        BytecodeExpression rowEntryBuilder = generateMetafactory(RowValueBuilder.class, serializeState, ImmutableList.of(thisVariable));
        body.append(out.cast(RowBlockBuilder.class).invoke("buildEntry", void.class, rowEntryBuilder));
    }

    private static MethodDefinition generateSerializeStateMethod(ClassDefinition definition, List<StateFieldAndDescriptor> stateFieldAndDescriptors, CallSiteBinder callSiteBinder)
    {
        Parameter fieldBuilders = arg("fieldBuilders", type(List.class, BlockBuilder.class));
        // public so the LambdaCapture bootstrap can find it with findVirtual
        MethodDefinition method = definition.declareMethod(a(PUBLIC), "serializeState", type(void.class), fieldBuilders);

        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        for (int i = 0; i < stateFieldAndDescriptors.size(); i++) {
            StateFieldAndDescriptor stateFieldAndDescriptor = stateFieldAndDescriptors.get(i);
            BytecodeExpression stateSerializer = loadConstant(callSiteBinder, stateFieldAndDescriptor.descriptor().getSerializer(), AccumulatorStateSerializer.class);
            BytecodeExpression state = thisVariable.getField(stateFieldAndDescriptor.stateField());
            BytecodeExpression fieldBuilder = fieldBuilders.invoke("get", Object.class, constantInt(i)).cast(BlockBuilder.class);
            body.append(stateSerializer.invoke("serialize", void.class, state.cast(AccumulatorState.class), fieldBuilder));
        }
        body.ret();
        return method;
    }

    private static void generateGroupedEvaluateFinal(
            ClassDefinition definition,
            List<FieldDefinition> stateFields,
            MethodHandle outputFunction,
            CallSiteBinder callSiteBinder)
    {
        Parameter groupId = arg("groupId", int.class);
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.declareMethod(a(PUBLIC), "evaluateFinal", type(void.class), groupId, out);

        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        List<BytecodeExpression> states = new ArrayList<>();

        for (FieldDefinition stateField : stateFields) {
            BytecodeExpression state = thisVariable.getField(stateField);
            body.append(state.invoke("setGroupId", void.class, groupId));
            states.add(state);
        }

        body.comment("output(state_0, state_1, ..., out)");
        List<BytecodeExpression> outputArguments = new ArrayList<>(states);
        outputArguments.add(out);
        body.append(invoke(callSiteBinder.bind(outputFunction), "output", outputArguments));

        body.ret();
    }

    private static void generateEvaluateFinal(
            ClassDefinition definition,
            String methodName,
            List<FieldDefinition> stateFields,
            MethodHandle outputFunction,
            CallSiteBinder callSiteBinder)
    {
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.declareMethod(
                a(PUBLIC),
                methodName,
                type(void.class),
                out);

        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        List<BytecodeExpression> states = new ArrayList<>();

        for (FieldDefinition stateField : stateFields) {
            BytecodeExpression state = thisVariable.getField(stateField);
            states.add(state);
        }

        body.comment("output(state_0, state_1, ..., out)");
        List<BytecodeExpression> outputArguments = new ArrayList<>(states);
        outputArguments.add(out);
        body.append(invoke(callSiteBinder.bind(outputFunction), "output", outputArguments));

        body.ret();
    }

    private static void generatePrepareFinal(ClassDefinition definition)
    {
        MethodDefinition method = definition.declareMethod(
                a(PUBLIC),
                "prepareFinal",
                type(void.class),
                arg("updateMemory", UpdateMemory.class));
        method.getBody().ret();
    }

    private static void generateNonGroupedPrepareFinal(ClassDefinition definition)
    {
        MethodDefinition method = definition.declareMethod(
                a(PUBLIC),
                "prepareFinal",
                type(boolean.class),
                arg("updateMemory", UpdateMemory.class));
        method.getBody().append(constantTrue().ret());
    }

    private static void generateConstructor(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> stateFieldAndDescriptors,
            List<FieldDefinition> lambdaProviderFields,
            CallSiteBinder callSiteBinder,
            boolean grouped)
    {
        Parameter lambdaProviders = arg("lambdaProviders", type(List.class, Supplier.class));
        MethodDefinition method = definition.declareConstructor(
                a(PUBLIC),
                lambdaProviders);

        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class);

        body.append(generateRequireNotNull(lambdaProviders));
        initializeStateFields(method, stateFieldAndDescriptors, callSiteBinder, grouped);
        initializeLambdaProviderFields(method, lambdaProviderFields, lambdaProviders);

        body.ret();
    }

    private static void initializeStateFields(
            MethodDefinition method,
            List<StateFieldAndDescriptor> stateFieldAndDescriptors,
            CallSiteBinder callSiteBinder,
            boolean grouped)
    {
        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        for (StateFieldAndDescriptor fieldAndDescriptor : stateFieldAndDescriptors) {
            // the serializer and factory are class data constants; only the state instance lives in a field
            FieldDefinition stateField = fieldAndDescriptor.stateField();
            BytecodeExpression stateFactory = loadConstant(callSiteBinder, fieldAndDescriptor.descriptor().getFactory(), AccumulatorStateFactory.class);
            BytecodeExpression createStateInstance = stateFactory.invoke(grouped ? "createGroupedState" : "createSingleState", AccumulatorState.class);
            body.append(thisVariable.setField(stateField, createStateInstance.cast(stateField.getType())));
            body.append(generateRequireNotNull(thisVariable, stateField));
        }
    }

    private static void initializeLambdaProviderFields(MethodDefinition method, List<FieldDefinition> lambdaProviderFields, Parameter lambdaProviders)
    {
        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        for (int i = 0; i < lambdaProviderFields.size(); i++) {
            body.append(thisVariable.setField(
                    lambdaProviderFields.get(i),
                    lambdaProviders.invoke("get", Object.class, constantInt(i))
                            .cast(Supplier.class)));
            body.append(generateRequireNotNull(thisVariable, lambdaProviderFields.get(i)));
        }
    }

    private static void generateCopyConstructor(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> stateFieldAndDescriptors,
            List<FieldDefinition> lambdaProviderFields)
    {
        // The accumulator is a hidden class, which cannot appear in the descriptors of its
        // own declared methods, so the source is passed as Object and cast in the body
        Parameter sourceArgument = arg("source", Object.class);
        MethodDefinition method = definition.declareConstructor(
                a(PUBLIC),
                sourceArgument);

        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class);

        body.append(generateRequireNotNull(sourceArgument));
        Variable source = method.getScope().declareVariable(definition.getType(), "typedSource");
        body.append(source.set(sourceArgument.cast(definition.getType())));

        for (StateFieldAndDescriptor descriptor : stateFieldAndDescriptors) {
            FieldDefinition stateField = descriptor.stateField();
            body.append(thisVariable.setField(stateField, source.getField(stateField).invoke("copy", AccumulatorState.class).cast(stateField.getType())));
            body.append(generateRequireNotNull(thisVariable, stateField));
        }

        for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
            body.append(thisVariable.setField(lambdaProviderField, source.getField(lambdaProviderField)));
            body.append(generateRequireNotNull(thisVariable, lambdaProviderField));
        }

        body.ret();
    }

    private static void generateCopy(ClassDefinition definition, Class<?> returnType)
    {
        MethodDefinition copy = definition.declareMethod(a(PUBLIC), "copy", type(returnType));
        copy.getBody()
                // cast the result so the verifier never checks assignability of the hidden
                // class, which it can only do by resolving the class name
                .append(newInstance(definition.getType(), copy.getScope().getThis().cast(Object.class)).cast(returnType).ret());
    }

    private static BytecodeExpression generateRequireNotNull(Variable variable)
    {
        return generateRequireNotNull(variable, variable.getName() + " is null");
    }

    private static BytecodeExpression generateRequireNotNull(Variable variable, FieldDefinition field)
    {
        return generateRequireNotNull(variable.getField(field), field.getName() + " is null");
    }

    private static BytecodeExpression generateRequireNotNull(BytecodeExpression expression, String message)
    {
        return invokeStatic(Objects.class, "requireNonNull", Object.class, expression.cast(Object.class), constantString(message))
                .cast(expression.getType());
    }

    private static AggregationImplementation normalizeAggregationMethods(AggregationImplementation implementation)
    {
        // change aggregations state variables to simply AccumulatorState to avoid any class loader issues in generated code
        int lambdaParameterCount = implementation.getLambdaInterfaces().size();
        AggregationImplementation.Builder builder = AggregationImplementation.builder();
        builder.inputFunction(normalizeParameters(implementation.getInputFunction(), lambdaParameterCount));
        implementation.getCombineFunction()
                .map(combineFunction -> normalizeParameters(combineFunction, lambdaParameterCount))
                .ifPresent(builder::combineFunction);
        builder.outputFunction(normalizeParameters(implementation.getOutputFunction(), 0));
        builder.accumulatorStateDescriptors(implementation.getAccumulatorStateDescriptors());
        builder.lambdaInterfaces(implementation.getLambdaInterfaces());
        implementation.getWindowAccumulator().ifPresent(builder::windowAccumulator);
        return builder.build();
    }

    private static MethodHandle normalizeParameters(MethodHandle function, int lambdaParameterCount)
    {
        Class<?>[] parameterTypes = function.type().parameterArray();
        for (int i = 0; i < parameterTypes.length; i++) {
            Class<?> parameterType = parameterTypes[i];
            if (AccumulatorState.class.isAssignableFrom(parameterType)) {
                parameterTypes[i] = AccumulatorState.class;
            }
            else if (ValueBlock.class.isAssignableFrom(parameterType)) {
                parameterTypes[i] = ValueBlock.class;
            }
        }
        for (int i = parameterTypes.length - lambdaParameterCount; i < parameterTypes.length; i++) {
            parameterTypes[i] = Object.class;
        }
        MethodType newType = MethodType.methodType(function.type().returnType(), parameterTypes);
        return MethodHandles.explicitCastArguments(function, newType);
    }

    private record StateFieldAndDescriptor(AccumulatorStateDescriptor<?> descriptor, FieldDefinition stateField)
    {
        private StateFieldAndDescriptor
        {
            requireNonNull(descriptor, "descriptor is null");
            requireNonNull(stateField, "stateField is null");
        }
    }
}
