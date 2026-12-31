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
import io.airlift.classfile.BoundMethodHandle;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.airlift.slice.Slice;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.UpdateMemory;
import io.trino.operator.aggregation.AccumulatorFactory.RawInputFunction;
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

import java.lang.constant.MethodTypeDesc;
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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.aggregation.AggregationLoopBuilder.buildLoop;
import static io.trino.operator.aggregation.AggregationMaskCompiler.generateAggregationMaskBuilder;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.constant.ConstantDescs.CD_Object;
import static java.lang.constant.ConstantDescs.CD_void;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public final class AccumulatorCompiler
{
    // Five arguments cover every built-in aggregation, including listagg, while limiting
    // specialization to 243 encoding combinations.
    private static final int MAX_SPECIALIZED_LOOP_ARGUMENTS = 5;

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

    // Prefer the existing lambda constructor when both are present so providers are never discarded.
    static final List<List<Class<?>>> SUPPORTED_WINDOW_ACCUMULATOR_CONSTRUCTORS = ImmutableList.of(
            ImmutableList.of(List.class),
            ImmutableList.of(BoundSignature.class),
            ImmutableList.of());
    static final String SUPPORTED_WINDOW_ACCUMULATOR_CONSTRUCTORS_DESCRIPTION = "no-arg, (List), or (BoundSignature)";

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
                specializedLoops,
                false);

        // Accumulators over states from the caller get a class of their own, and with it their own
        // input loop. The planner shares one factory per function, so with a single class the
        // loop's state calls would see both the per-field and the flat state classes,
        // become megamorphic, and stop inlining, slowing both kinds of accumulator down.
        // Only hash aggregations that store their states flat need the class, so it is generated on first use.
        AggregationImplementation normalizedImplementation = implementation;
        Supplier<Constructor<? extends GroupedAccumulator>> groupedAccumulatorWithStatesConstructor = () -> generateAccumulatorClass(
                boundSignature,
                GroupedAccumulator.class,
                normalizedImplementation,
                argumentNullable,
                specializedLoops,
                true);

        Constructor<? extends Accumulator> accumulatorConstructor = generateAccumulatorClass(
                boundSignature,
                Accumulator.class,
                implementation,
                argumentNullable,
                specializedLoops,
                false);

        List<Integer> nonNullArguments = new ArrayList<>();
        for (int argumentIndex = 0; argumentIndex < argumentNullable.size(); argumentIndex++) {
            if (!argumentNullable.get(argumentIndex)) {
                nonNullArguments.add(argumentIndex);
            }
        }
        Constructor<? extends AggregationMaskBuilder> maskBuilderConstructor = generateAggregationMaskBuilder(
                nonNullArguments.stream().mapToInt(Integer::intValue).toArray());

        // the lambdas are supplied to each accumulator, so the input function alone cannot add input
        Optional<RawInputFunction> rawInputFunction = Optional.empty();
        if (implementation.getLambdaInterfaces().isEmpty()) {
            rawInputFunction = Optional.of(new RawInputFunction(boundSignature.toString(), implementation.getInputFunction()));
        }

        return new CompiledAccumulatorFactory(
                accumulatorConstructor,
                groupedAccumulatorConstructor,
                groupedAccumulatorWithStatesConstructor,
                implementation.getAccumulatorStateDescriptors(),
                rawInputFunction,
                implementation.getLambdaInterfaces(),
                maskBuilderConstructor);
    }

    private static <T> Constructor<? extends T> generateAccumulatorClass(
            BoundSignature boundSignature,
            Class<T> accumulatorInterface,
            AggregationImplementation implementation,
            List<Boolean> argumentNullable,
            boolean specializedLoops,
            boolean statesFromCaller)
    {
        boolean grouped = accumulatorInterface == GroupedAccumulator.class;
        checkArgument(grouped || !statesFromCaller, "only grouped accumulators take states from the caller");

        ClassDefinition definition = ClassDefinition.define(makeClassDesc(boundSignature.getName().functionName() + accumulatorInterface.getSimpleName() + (statesFromCaller ? "WithStates" : "")))
                .access(PUBLIC, FINAL)
                .addInterface(accumulatorInterface);

        List<StateFieldAndDescriptor> states = generateStateFields(definition, implementation, grouped);
        List<FieldDefinition> stateFields = states.stream()
                .map(StateFieldAndDescriptor::stateField)
                .collect(toImmutableList());
        List<FieldDefinition> lambdaProviderFields = generateLambdaProviderFields(definition, implementation.getLambdaInterfaces().size());

        if (statesFromCaller) {
            generateConstructorWithStates(definition, stateFields, lambdaProviderFields);
        }
        else {
            generateConstructor(definition, states, lambdaProviderFields, grouped, true);
        }
        if (!grouped) {
            generateCopy(definition, stateFields, lambdaProviderFields, Accumulator.class);
        }

        generateAddInput(
                definition,
                specializedLoops,
                stateFields,
                argumentNullable,
                lambdaProviderFields,
                implementation.getInputFunction(),
                grouped);
        generateGetEstimatedSize(definition, stateFields);

        if (grouped) {
            generateSetGroupCount(definition, stateFields);
            generateCompactIfNecessary(definition, stateFields);
        }

        generateAddIntermediateAsCombine(
                definition,
                states,
                lambdaProviderFields,
                implementation.getCombineFunction(),
                grouped);

        if (grouped) {
            generateGroupedEvaluateIntermediate(definition, states);
            generateGroupedEvaluateFinal(definition, stateFields, implementation.getOutputFunction());
            generatePrepareFinal(definition);
        }
        else {
            generateEvaluateIntermediate(definition, states);
            generateEvaluateFinal(definition, "evaluateFinal", stateFields, implementation.getOutputFunction());
            generateNonGroupedPrepareFinal(definition);
        }

        Class<? extends T> accumulatorClass = defineHiddenClass(definition.build(), accumulatorInterface);
        try {
            if (statesFromCaller) {
                return accumulatorClass.getConstructor(List.class, List.class);
            }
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
        Optional<Class<? extends WindowAccumulator>> windowAccumulator = implementation.getWindowAccumulator();
        if (windowAccumulator.isPresent()) {
            return createWindowAccumulatorFactory(boundSignature, windowAccumulator.orElseThrow());
        }

        // change types used in Aggregation methods to types used in the core Trino engine to simplify code generation
        implementation = normalizeAggregationMethods(implementation);

        List<Boolean> argumentNullable = functionNullability.getArgumentNullable()
                .subList(0, functionNullability.getArgumentNullable().size() - implementation.getLambdaInterfaces().size());

        boolean combinable = isCombinable(boundSignature, implementation);

        ClassDefinition definition = ClassDefinition.define(makeClassDesc(boundSignature.getName().functionName() + WindowAccumulator.class.getSimpleName()))
                .access(PUBLIC, FINAL)
                .addInterface(combinable ? CombinableWindowAccumulator.class : WindowAccumulator.class);

        List<StateFieldAndDescriptor> states = generateStateFields(definition, implementation, false);
        List<FieldDefinition> stateFields = states.stream()
                .map(StateFieldAndDescriptor::stateField)
                .collect(toImmutableList());
        List<FieldDefinition> lambdaProviderFields = generateLambdaProviderFields(definition, implementation.getLambdaInterfaces().size());

        generateConstructor(definition, states, lambdaProviderFields, false, false);
        generateCopy(definition, stateFields, lambdaProviderFields, WindowAccumulator.class);
        generateAddInputWindowIndex(
                definition,
                stateFields,
                argumentNullable,
                lambdaProviderFields,
                implementation.getInputFunction());

        if (combinable) {
            generateWindowCombine(
                    definition,
                    stateFields,
                    lambdaProviderFields,
                    implementation.getCombineFunction().orElseThrow());
        }

        generateEvaluateFinal(definition, "output", stateFields, implementation.getOutputFunction());
        generateGetEstimatedSize(definition, stateFields);

        Class<? extends WindowAccumulator> windowAccumulatorClass = defineHiddenClass(definition.build(), WindowAccumulator.class);
        return createGeneratedWindowAccumulatorFactory(windowAccumulatorClass);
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

    private static List<StateFieldAndDescriptor> generateStateFields(
            ClassDefinition definition,
            AggregationImplementation implementation,
            boolean grouped)
    {
        List<AccumulatorStateDescriptor<?>> descriptors = implementation.getAccumulatorStateDescriptors();
        ImmutableList.Builder<StateFieldAndDescriptor> fields = ImmutableList.builderWithExpectedSize(descriptors.size());
        for (int index = 0; index < descriptors.size(); index++) {
            fields.add(new StateFieldAndDescriptor(
                    descriptors.get(index),
                    definition.field("state_" + index, grouped ? GroupedAccumulatorState.class : AccumulatorState.class)
                            .access(PRIVATE, FINAL)
                            .build()));
        }
        return fields.build();
    }

    private static List<FieldDefinition> generateLambdaProviderFields(ClassDefinition definition, int lambdaCount)
    {
        ImmutableList.Builder<FieldDefinition> fields = ImmutableList.builderWithExpectedSize(lambdaCount);
        for (int index = 0; index < lambdaCount; index++) {
            fields.add(definition.field("lambdaProvider_" + index, Supplier.class)
                    .access(PRIVATE, FINAL)
                    .build());
        }
        return fields.build();
    }

    private static Function<List<Supplier<Object>>, WindowAccumulator> createGeneratedWindowAccumulatorFactory(
            Class<? extends WindowAccumulator> windowAccumulator)
    {
        try {
            Constructor<? extends WindowAccumulator> constructor = windowAccumulator.getConstructor(List.class);
            return lambdaProviders -> instantiateWindowAccumulator(constructor, lambdaProviders);
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * @return a factory for window accumulators with provided lambda parameter providers
     */
    private static Function<List<Supplier<Object>>, WindowAccumulator> createWindowAccumulatorFactory(
            BoundSignature boundSignature,
            Class<? extends WindowAccumulator> windowAccumulator)
    {
        for (List<Class<?>> parameterTypes : SUPPORTED_WINDOW_ACCUMULATOR_CONSTRUCTORS) {
            try {
                Constructor<? extends WindowAccumulator> constructor = windowAccumulator.getConstructor(parameterTypes.toArray(Class<?>[]::new));
                if (parameterTypes.equals(ImmutableList.of(BoundSignature.class))) {
                    return _ -> instantiateWindowAccumulator(constructor, boundSignature);
                }
                if (parameterTypes.equals(ImmutableList.of(List.class))) {
                    return lambdaProviders -> instantiateWindowAccumulator(constructor, lambdaProviders);
                }
                return _ -> instantiateWindowAccumulator(constructor);
            }
            catch (NoSuchMethodException _) {
            }
        }
        throw new RuntimeException("Window accumulator '%s' must have a public %s constructor"
                .formatted(windowAccumulator.getName(), SUPPORTED_WINDOW_ACCUMULATOR_CONSTRUCTORS_DESCRIPTION));
    }

    private static WindowAccumulator instantiateWindowAccumulator(Constructor<? extends WindowAccumulator> constructor, Object... arguments)
    {
        try {
            return constructor.newInstance(arguments);
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static void generateConstructor(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> states,
            List<FieldDefinition> lambdaProviderFields,
            boolean grouped,
            boolean requireLambdaProviders)
    {
        Parameter lambdaProviders = arg("lambdaProviders", List.class);
        MethodDefinition constructor = definition.constructor(lambdaProviders).access(PUBLIC);
        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();

        body.invokeSuperConstructor();
        if (requireLambdaProviders) {
            body.append(generateRequireNonNull(lambdaProviders, "lambdaProviders is null"));
        }
        for (StateFieldAndDescriptor state : states) {
            // the serializer and factory are class data constants; only the state instance lives in a field
            FieldDefinition stateField = state.stateField();
            BytecodeExpression stateFactory = boundConstant(state.descriptor().getFactory(), AccumulatorStateFactory.class);
            BytecodeExpression stateInstance = stateFactory.invoke(
                    grouped ? "createGroupedState" : "createSingleState",
                    AccumulatorState.class);
            body.append(thisVariable.setField(stateField, stateInstance.cast(stateField.type())))
                    .append(generateRequireNonNull(thisVariable, stateField));
        }

        appendSetLambdaProviderFields(body, thisVariable, lambdaProviderFields, lambdaProviders);
        body.ret();
    }

    /**
     * Generates a constructor taking the grouped states from the caller instead of creating them
     * with the state factories, so the states of several accumulators can share storage.
     */
    private static void generateConstructorWithStates(
            ClassDefinition definition,
            List<FieldDefinition> stateFields,
            List<FieldDefinition> lambdaProviderFields)
    {
        Parameter lambdaProviders = arg("lambdaProviders", List.class);
        Parameter states = arg("states", List.class);
        MethodDefinition constructor = definition.constructor(lambdaProviders, states).access(PUBLIC);
        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();

        body.invokeSuperConstructor();
        body.append(generateRequireNonNull(lambdaProviders, "lambdaProviders is null"));
        body.append(generateRequireNonNull(states, "states is null"));
        for (int index = 0; index < stateFields.size(); index++) {
            FieldDefinition stateField = stateFields.get(index);
            body.append(thisVariable.setField(
                            stateField,
                            states.invoke("get", Object.class, constantInt(index)).cast(stateField.type())))
                    .append(generateRequireNonNull(thisVariable, stateField));
        }

        appendSetLambdaProviderFields(body, thisVariable, lambdaProviderFields, lambdaProviders);
        body.ret();
    }

    private static void appendSetLambdaProviderFields(
            CodeBlock.Builder body,
            Variable thisVariable,
            List<FieldDefinition> lambdaProviderFields,
            Parameter lambdaProviders)
    {
        for (int index = 0; index < lambdaProviderFields.size(); index++) {
            FieldDefinition field = lambdaProviderFields.get(index);
            body.append(thisVariable.setField(
                            field,
                            lambdaProviders.invoke("get", Object.class, constantInt(index)).cast(Supplier.class)))
                    .append(generateRequireNonNull(thisVariable, field));
        }
    }

    private static void generateCopy(
            ClassDefinition definition,
            List<FieldDefinition> stateFields,
            List<FieldDefinition> lambdaProviderFields,
            Class<?> returnType)
    {
        // A hidden class cannot name itself in a method descriptor, so pass the source as Object.
        Parameter sourceObject = arg("sourceObject", Object.class);
        MethodDefinition constructor = definition.constructor(sourceObject).access(PRIVATE);
        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();

        body.invokeSuperConstructor();
        body.append(generateRequireNonNull(sourceObject, "sourceObject is null"));
        Variable source = body.declare("source", sourceObject.cast(definition.type()));

        for (FieldDefinition stateField : stateFields) {
            body.append(thisVariable.setField(
                            stateField,
                            source.getField(stateField)
                                    .invoke("copy", AccumulatorState.class)
                                    .cast(stateField.type())))
                    .append(generateRequireNonNull(thisVariable, stateField));
        }
        for (FieldDefinition field : lambdaProviderFields) {
            body.append(thisVariable.setField(field, source.getField(field)))
                    .append(generateRequireNonNull(thisVariable, field));
        }
        body.ret();

        MethodDefinition copy = definition.method("copy", returnType).access(PUBLIC);
        copy.body().ret(newInstance(
                definition.type(),
                MethodTypeDesc.of(CD_void, CD_Object),
                copy.thisVariable().cast(Object.class))
                .cast(returnType));
    }

    private static void generateGetEstimatedSize(ClassDefinition definition, List<FieldDefinition> stateFields)
    {
        MethodDefinition method = definition.method("getEstimatedSize", long.class).access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable estimatedSize = body.declare("estimatedSize", constantLong(0));
        for (FieldDefinition stateField : stateFields) {
            body.append(estimatedSize.set(
                    estimatedSize.add(method.thisVariable().getField(stateField).invoke("getEstimatedSize", long.class))));
        }
        body.ret(estimatedSize);
    }

    private static void generateCompactIfNecessary(ClassDefinition definition, List<FieldDefinition> stateFields)
    {
        Parameter memoryContext = arg("memoryContext", LocalMemoryContext.class);
        MethodDefinition method = definition.method("compactIfNecessary", void.class, memoryContext).access(PUBLIC);
        for (FieldDefinition field : stateFields) {
            method.body().append(invokeStatic(
                    AccumulatorCompiler.class,
                    "compactIfNecessary",
                    void.class,
                    method.thisVariable().getField(field),
                    memoryContext));
        }
        method.body().ret();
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
        MethodDefinition method = definition.method("setGroupCount", void.class, groupCount).access(PUBLIC);
        for (FieldDefinition stateField : stateFields) {
            method.body().append(method.thisVariable().getField(stateField).invoke("ensureCapacity", void.class, groupCount));
        }
        method.body().ret();
    }

    private static void generateAddInput(
            ClassDefinition definition,
            boolean specializedLoops,
            List<FieldDefinition> stateFields,
            List<Boolean> argumentNullable,
            List<FieldDefinition> lambdaProviderFields,
            MethodHandle inputFunction,
            boolean grouped)
    {
        List<Parameter> parameters = new ArrayList<>();
        Parameter groupIds = null;
        if (grouped) {
            groupIds = arg("groupIds", int[].class);
            parameters.add(groupIds);
        }
        Parameter arguments = arg("arguments", Page.class);
        Parameter mask = arg("mask", AggregationMask.class);
        parameters.add(arguments);
        parameters.add(mask);

        BytecodeExpression fromPosition = constantInt(0);
        BytecodeExpression toPosition = mask.invoke("getPositionCount", int.class);
        if (grouped) {
            Parameter fromPositionParameter = arg("fromPosition", int.class);
            parameters.add(fromPositionParameter);
            fromPosition = fromPositionParameter;
            Parameter toPositionParameter = arg("toPosition", int.class);
            parameters.add(toPositionParameter);
            toPosition = toPositionParameter;
        }

        MethodDefinition method = definition.method("addInput", void.class, parameters.toArray(Parameter[]::new)).access(PUBLIC);
        CodeBlock.Builder body = method.body();
        List<Variable> blocks = new ArrayList<>(argumentNullable.size());
        for (int index = 0; index < argumentNullable.size(); index++) {
            blocks.add(body.declare("block" + index, arguments.invoke("getBlock", Block.class, constantInt(index))));
        }

        body.append(generateInputForLoop(
                        specializedLoops,
                        method.thisVariable(),
                        stateFields,
                        inputFunction,
                        blocks,
                        lambdaProviderFields,
                        mask,
                        fromPosition,
                        toPosition,
                        Optional.ofNullable(groupIds)))
                .ret();
    }

    private static CodeBlock generateInputForLoop(
            boolean specializedLoops,
            Variable thisVariable,
            List<FieldDefinition> stateFields,
            MethodHandle inputFunction,
            List<Variable> parameterVariables,
            List<FieldDefinition> lambdaProviderFields,
            Parameter mask,
            BytecodeExpression fromPosition,
            BytecodeExpression toPosition,
            Optional<Parameter> groupIds)
    {
        if (specializedLoops && parameterVariables.size() <= MAX_SPECIALIZED_LOOP_ARGUMENTS) {
            MethodHandle mainLoop = buildLoop(inputFunction, stateFields.size(), parameterVariables.size(), groupIds.isPresent());
            List<BytecodeExpression> parameters = new ArrayList<>();
            parameters.add(mask);
            parameters.add(fromPosition);
            parameters.add(toPosition);
            groupIds.ifPresent(parameters::add);
            for (FieldDefinition stateField : stateFields) {
                parameters.add(thisVariable.getField(stateField));
            }
            parameters.addAll(parameterVariables);
            for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
                parameters.add(thisVariable.getField(lambdaProviderField).invoke("get", Object.class));
            }
            return block(boundMethodHandle(mainLoop).invoke(parameters.toArray(BytecodeExpression[]::new)));
        }

        CodeBlock.Builder body = blockBuilder();
        List<Variable> lambdaProviders = new ArrayList<>(lambdaProviderFields.size());
        for (int index = 0; index < lambdaProviderFields.size(); index++) {
            lambdaProviders.add(body.declare(
                    "lambdaProvider" + index,
                    thisVariable.getField(lambdaProviderFields.get(index)).invoke("get", Object.class)));
        }
        List<Variable> valueBlocks = new ArrayList<>(parameterVariables.size());
        for (int index = 0; index < parameterVariables.size(); index++) {
            valueBlocks.add(body.declare(
                    "valueBlock" + index,
                    parameterVariables.get(index).invoke("getUnderlyingValueBlock", ValueBlock.class)));
        }

        Variable position = body.declare(int.class, "position");
        Variable end = body.declare(int.class, "end");
        Variable selectedPositions = body.declare(int[].class, "selectedPositions");
        Variable selectedPosition = body.declare(int.class, "selectedPosition");

        BoundMethodHandle boundInputFunction = boundMethodHandle(inputFunction);

        Statement selectAllLoop = ForLoop.builder()
                .initialize(blockBuilder()
                        .append(end.set(toPosition))
                        .append(position.set(fromPosition))
                        .build())
                .condition(position.lessThan(end))
                .update(position.increment())
                .body(generateInvokeInputFunction(
                        thisVariable,
                        stateFields,
                        position,
                        parameterVariables,
                        valueBlocks,
                        lambdaProviders,
                        boundInputFunction,
                        groupIds))
                .build();

        Statement selectedLoop = ForLoop.builder()
                .initialize(blockBuilder()
                        .append(end.set(mask.invoke("countSelectedPositionsBefore", int.class, toPosition)))
                        .append(selectedPositions.set(mask.invoke("getSelectedPositions", int[].class)))
                        .append(position.set(mask.invoke("countSelectedPositionsBefore", int.class, fromPosition)))
                        .build())
                .condition(position.lessThan(end))
                .update(position.increment())
                .body(blockBuilder()
                        .append(selectedPosition.set(selectedPositions.getElement(position)))
                        .append(generateInvokeInputFunction(
                                thisVariable,
                                stateFields,
                                selectedPosition,
                                parameterVariables,
                                valueBlocks,
                                lambdaProviders,
                                boundInputFunction,
                                groupIds))
                        .build())
                .build();

        body.append(IfStatement.builder()
                .condition(mask.invoke("isSelectAll", boolean.class))
                .then(selectAllLoop)
                .otherwise(selectedLoop)
                .build());
        return body.build();
    }

    private static CodeBlock generateInvokeInputFunction(
            Variable thisVariable,
            List<FieldDefinition> stateFields,
            Variable position,
            List<Variable> parameterVariables,
            List<Variable> valueBlocks,
            List<Variable> lambdaProviders,
            BoundMethodHandle boundInputFunction,
            Optional<Parameter> groupIds)
    {
        CodeBlock.Builder body = blockBuilder().comment("Call input function with unpacked Block arguments");
        if (groupIds.isPresent()) {
            appendSetGroupIds(body, thisVariable, stateFields, groupIds.orElseThrow(), position);
        }

        List<BytecodeExpression> parameters = new ArrayList<>();
        for (FieldDefinition stateField : stateFields) {
            parameters.add(thisVariable.getField(stateField));
        }
        for (int index = 0; index < parameterVariables.size(); index++) {
            parameters.add(valueBlocks.get(index));
            parameters.add(parameterVariables.get(index).invoke("getUnderlyingValuePosition", int.class, position));
        }
        parameters.addAll(lambdaProviders);
        body.append(boundInputFunction.invoke(parameters.toArray(BytecodeExpression[]::new)));
        return body.build();
    }

    private static void appendSetGroupIds(
            CodeBlock.Builder body,
            Variable thisVariable,
            List<FieldDefinition> stateFields,
            Parameter groupIds,
            Variable position)
    {
        if (stateFields.size() == 1) {
            body.append(thisVariable.getField(getOnlyElement(stateFields)).invoke("setGroupId", void.class, groupIds.getElement(position)));
            return;
        }
        if (!stateFields.isEmpty()) {
            Variable groupId = body.declare("groupId", groupIds.getElement(position));
            for (FieldDefinition stateField : stateFields) {
                body.append(thisVariable.getField(stateField).invoke("setGroupId", void.class, groupId));
            }
        }
    }

    private static void generateAddInputWindowIndex(
            ClassDefinition definition,
            List<FieldDefinition> stateFields,
            List<Boolean> argumentNullable,
            List<FieldDefinition> lambdaProviderFields,
            MethodHandle inputFunction)
    {
        // TODO: implement masking based on maskChannel field once Window Functions support DISTINCT arguments to the functions.
        Parameter index = arg("index", WindowIndex.class);
        Parameter startPosition = arg("startPosition", int.class);
        Parameter endPosition = arg("endPosition", int.class);
        MethodDefinition method = definition.method("addInput", void.class, index, startPosition, endPosition).access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable position = body.declare(int.class, "position");

        CodeBlock.Builder invokeInput = blockBuilder();
        List<Variable> inputBlocks = new ArrayList<>(argumentNullable.size());
        Variable inputBlockPosition = null;
        if (!argumentNullable.isEmpty()) {
            // WindowIndex is built on PagesIndex, which simply wraps Blocks
            // and currently does not understand ValueBlocks.
            // Until PagesIndex is updated to understand ValueBlocks, the
            // input function parameters must be directly unwrapped to ValueBlocks.
            inputBlockPosition = invokeInput.declare(
                    "inputBlockPosition",
                    index.cast(InternalWindowIndex.class).invoke("getRawBlockPosition", int.class, position));
            for (int channel = 0; channel < argumentNullable.size(); channel++) {
                inputBlocks.add(invokeInput.declare(
                        "inputBlock" + channel,
                        index.cast(InternalWindowIndex.class).invoke("getRawBlock", Block.class, constantInt(channel), position)));
            }
        }

        List<BytecodeExpression> parameters = new ArrayList<>();
        for (FieldDefinition stateField : stateFields) {
            parameters.add(method.thisVariable().getField(stateField));
        }
        for (Variable inputBlock : inputBlocks) {
            parameters.add(inputBlock.invoke("getUnderlyingValueBlock", ValueBlock.class));
            parameters.add(inputBlock.invoke("getUnderlyingValuePosition", int.class, inputBlockPosition));
        }
        for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
            parameters.add(method.thisVariable().getField(lambdaProviderField).invoke("get", Object.class));
        }
        invokeInput.append(boundMethodHandle(inputFunction).invoke(parameters.toArray(BytecodeExpression[]::new)));

        Optional<BytecodeExpression> anyNull = anyParametersAreNull(argumentNullable, index, position);
        Statement loopBody = anyNull.isPresent()
                ? IfStatement.builder()
                  .condition(anyNull.orElseThrow())
                  .otherwise(invokeInput.build())
                  .build()
                : invokeInput.build();

        body.append(ForLoop.builder()
                        .initialize(position.set(startPosition))
                        .condition(position.lessThanOrEqual(endPosition))
                        .update(position.increment())
                        .body(loopBody)
                        .build())
                .ret();
    }

    private static void generateWindowCombine(
            ClassDefinition definition,
            List<FieldDefinition> stateFields,
            List<FieldDefinition> lambdaProviderFields,
            MethodHandle combineFunction)
    {
        Parameter otherArgument = arg("other", CombinableWindowAccumulator.class);
        MethodDefinition method = definition.method("combine", void.class, otherArgument).access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        Variable other = body.declare("typedOther", otherArgument.cast(definition.type()));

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
        body.append(boundMethodHandle(combineFunction).invoke(combineArguments.toArray(BytecodeExpression[]::new)))
                .ret();
    }

    private static Optional<BytecodeExpression> anyParametersAreNull(
            List<Boolean> argumentNullable,
            Parameter index,
            Variable position)
    {
        BytecodeExpression isNull = null;
        for (int inputChannel = 0; inputChannel < argumentNullable.size(); inputChannel++) {
            if (!argumentNullable.get(inputChannel)) {
                BytecodeExpression channelIsNull = index.invoke("isNull", boolean.class, constantInt(inputChannel), position);
                isNull = isNull == null ? channelIsNull : isNull.or(channelIsNull);
            }
        }
        return Optional.ofNullable(isNull);
    }

    private static void generateAddIntermediateAsCombine(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> states,
            List<FieldDefinition> lambdaProviderFields,
            Optional<MethodHandle> combineFunction,
            boolean grouped)
    {
        List<Parameter> parameters = new ArrayList<>();
        Parameter groupIds = null;
        if (grouped) {
            groupIds = arg("groupIds", int[].class);
            parameters.add(groupIds);
        }
        Parameter block = arg("block", Block.class);
        parameters.add(block);
        BytecodeExpression fromPosition = constantInt(0);
        BytecodeExpression toPosition = block.invoke("getPositionCount", int.class);
        if (grouped) {
            Parameter fromPositionParameter = arg("fromPosition", int.class);
            parameters.add(fromPositionParameter);
            fromPosition = fromPositionParameter;
            Parameter toPositionParameter = arg("toPosition", int.class);
            parameters.add(toPositionParameter);
            toPosition = toPositionParameter;
        }
        MethodDefinition method = definition.method("addIntermediate", void.class, parameters.toArray(Parameter[]::new)).access(PUBLIC);
        if (combineFunction.isEmpty()) {
            method.body().throwObject(newInstance(
                    UnsupportedOperationException.class,
                    constantString("Aggregation is not decomposable")));
            return;
        }

        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        List<BytecodeExpression> blocks = new ArrayList<>(states.size());
        if (states.size() == 1) {
            blocks.add(block);
        }
        else {
            Variable fields = body.declare("fields", invokeStatic(RowBlock.class, "getRowFieldsFromBlock", List.class, block));
            for (int index = 0; index < states.size(); index++) {
                blocks.add(body.declare(
                        "columnBlock_" + index,
                        fields.invoke("get", Object.class, constantInt(index)).cast(Block.class)));
            }
        }

        List<Variable> scratchStates = new ArrayList<>(states.size());
        for (int index = 0; index < states.size(); index++) {
            BytecodeExpression stateFactory = boundConstant(states.get(index).descriptor().getFactory(), AccumulatorStateFactory.class);
            scratchStates.add(body.declare(
                    "scratchState_" + index,
                    stateFactory.invoke("createSingleState", AccumulatorState.class)));
        }

        List<FieldDefinition> stateFields = states.stream()
                .map(StateFieldAndDescriptor::stateField)
                .collect(toImmutableList());

        Variable position = body.declare(int.class, "position");
        CodeBlock.Builder loopBody = blockBuilder();
        if (groupIds != null) {
            appendSetGroupIds(loopBody, thisVariable, stateFields, groupIds, position);
        }
        List<BytecodeExpression> combineArguments = new ArrayList<>();
        for (FieldDefinition stateField : stateFields) {
            combineArguments.add(thisVariable.getField(stateField));
        }
        for (int index = 0; index < states.size(); index++) {
            BytecodeExpression stateSerializer = boundConstant(states.get(index).descriptor().getSerializer(), AccumulatorStateSerializer.class);
            loopBody.append(stateSerializer.invoke(
                    "deserialize",
                    void.class,
                    blocks.get(index),
                    position,
                    scratchStates.get(index)));
            combineArguments.add(scratchStates.get(index));
        }
        for (FieldDefinition lambdaProviderField : lambdaProviderFields) {
            combineArguments.add(thisVariable.getField(lambdaProviderField).invoke("get", Object.class));
        }
        loopBody.append(boundMethodHandle(combineFunction.orElseThrow()).invoke(combineArguments.toArray(BytecodeExpression[]::new)));

        Variable end = body.declare("end", toPosition);
        body.append(ForLoop.builder()
                        .initialize(position.set(fromPosition))
                        .condition(position.lessThan(end))
                        .update(position.increment())
                        .body(IfStatement.builder()
                                .condition(block.invoke("isNull", boolean.class, position))
                                .otherwise(loopBody.build())
                                .build())
                        .build())
                .ret();
    }

    private static void generateGroupedEvaluateIntermediate(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> states)
    {
        Parameter groupId = arg("groupId", int.class);
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.method("evaluateIntermediate", void.class, groupId, out).access(PUBLIC);
        CodeBlock.Builder body = method.body();

        for (StateFieldAndDescriptor state : states) {
            body.append(method.thisVariable().getField(state.stateField()).invoke("setGroupId", void.class, groupId));
        }
        generateEvaluateIntermediate(definition, states, method, out);
    }

    private static void generateEvaluateIntermediate(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> states)
    {
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.method("evaluateIntermediate", void.class, out).access(PUBLIC);
        generateEvaluateIntermediate(definition, states, method, out);
    }

    private static void generateEvaluateIntermediate(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> states,
            MethodDefinition method,
            Parameter out)
    {
        CodeBlock.Builder body = method.body();
        if (states.size() == 1) {
            StateFieldAndDescriptor state = getOnlyElement(states);
            BytecodeExpression stateSerializer = boundConstant(state.descriptor().getSerializer(), AccumulatorStateSerializer.class);
            body.append(stateSerializer.invoke(
                            "serialize",
                            void.class,
                            method.thisVariable().getField(state.stateField()).cast(AccumulatorState.class),
                            out))
                    .ret();
            return;
        }

        MethodDefinition serializeState = generateSerializeStateMethod(definition, states);
        BytecodeExpression rowEntryBuilder = generateMetafactory(
                definition.type(),
                RowValueBuilder.class,
                serializeState,
                ImmutableList.of(method.thisVariable()));
        body.append(out.cast(RowBlockBuilder.class).invoke("buildEntry", void.class, rowEntryBuilder)).ret();
    }

    private static MethodDefinition generateSerializeStateMethod(
            ClassDefinition definition,
            List<StateFieldAndDescriptor> states)
    {
        Parameter fieldBuilders = arg("fieldBuilders", List.class);
        MethodDefinition method = definition.method("serializeState", void.class, fieldBuilders).access(PRIVATE);
        for (int index = 0; index < states.size(); index++) {
            StateFieldAndDescriptor state = states.get(index);
            BytecodeExpression stateSerializer = boundConstant(state.descriptor().getSerializer(), AccumulatorStateSerializer.class);
            BytecodeExpression fieldBuilder = fieldBuilders.invoke("get", Object.class, constantInt(index)).cast(BlockBuilder.class);
            method.body().append(stateSerializer.invoke(
                    "serialize",
                    void.class,
                    method.thisVariable().getField(state.stateField()).cast(AccumulatorState.class),
                    fieldBuilder));
        }
        method.body().ret();
        return method;
    }

    private static void generateGroupedEvaluateFinal(
            ClassDefinition definition,
            List<FieldDefinition> stateFields,
            MethodHandle outputFunction)
    {
        Parameter groupId = arg("groupId", int.class);
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.method("evaluateFinal", void.class, groupId, out).access(PUBLIC);
        List<BytecodeExpression> parameters = new ArrayList<>();
        for (FieldDefinition stateField : stateFields) {
            BytecodeExpression state = method.thisVariable().getField(stateField);
            method.body().append(state.invoke("setGroupId", void.class, groupId));
            parameters.add(state);
        }
        parameters.add(out);
        method.body().append(boundMethodHandle(outputFunction).invoke(parameters.toArray(BytecodeExpression[]::new))).ret();
    }

    private static void generateEvaluateFinal(
            ClassDefinition definition,
            String methodName,
            List<FieldDefinition> stateFields,
            MethodHandle outputFunction)
    {
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.method(methodName, void.class, out).access(PUBLIC);
        List<BytecodeExpression> parameters = new ArrayList<>();
        for (FieldDefinition stateField : stateFields) {
            parameters.add(method.thisVariable().getField(stateField));
        }
        parameters.add(out);
        method.body().append(boundMethodHandle(outputFunction).invoke(parameters.toArray(BytecodeExpression[]::new))).ret();
    }

    private static void generatePrepareFinal(ClassDefinition definition)
    {
        definition.method("prepareFinal", void.class, arg("updateMemory", UpdateMemory.class))
                .access(PUBLIC)
                .body()
                .ret();
    }

    private static void generateNonGroupedPrepareFinal(ClassDefinition definition)
    {
        definition.method("prepareFinal", boolean.class, arg("updateMemory", UpdateMemory.class))
                .access(PUBLIC)
                .body()
                .ret(constantTrue());
    }

    private static BytecodeExpression generateRequireNonNull(Variable variable, FieldDefinition field)
    {
        return generateRequireNonNull(variable.getField(field), field.name() + " is null");
    }

    private static BytecodeExpression generateRequireNonNull(BytecodeExpression expression, String message)
    {
        return invokeStatic(
                Objects.class,
                "requireNonNull",
                Object.class,
                expression.cast(Object.class),
                constantString(message));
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
        for (int index = 0; index < parameterTypes.length; index++) {
            Class<?> parameterType = parameterTypes[index];
            if (AccumulatorState.class.isAssignableFrom(parameterType)) {
                parameterTypes[index] = AccumulatorState.class;
            }
            else if (ValueBlock.class.isAssignableFrom(parameterType)) {
                parameterTypes[index] = ValueBlock.class;
            }
        }
        for (int index = parameterTypes.length - lambdaParameterCount; index < parameterTypes.length; index++) {
            parameterTypes[index] = Object.class;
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
