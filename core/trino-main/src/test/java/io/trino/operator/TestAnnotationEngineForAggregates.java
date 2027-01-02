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
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.connector.system.GlobalSystemConnector;
import io.trino.metadata.FunctionBinding;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.InternalFunctionDependencies;
import io.trino.metadata.MetadataManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlAggregationFunction;
import io.trino.operator.aggregation.ParametricAggregation;
import io.trino.operator.aggregation.ParametricAggregationImplementation;
import io.trino.operator.aggregation.state.LongState;
import io.trino.operator.aggregation.state.NullableDoubleState;
import io.trino.operator.aggregation.state.NullableLongState;
import io.trino.operator.aggregation.state.NullableLongStateSerializer;
import io.trino.operator.aggregation.state.TriStateBooleanState;
import io.trino.operator.aggregation.state.VarianceState;
import io.trino.operator.annotations.LiteralImplementationDependency;
import io.trino.operator.annotations.OperatorImplementationDependency;
import io.trino.operator.annotations.TypeImplementationDependency;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationFunctionMetadata;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Constraint;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.Name;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.function.TypeParameterSpecialization;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.NumericExpression;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TemplateParameter;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeTemplate;
import io.trino.spi.type.TypeTemplates;
import io.trino.sql.tree.QualifiedName;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.metadata.FunctionManager.createTestingFunctionManager;
import static io.trino.metadata.GlobalFunctionCatalog.BUILTIN_SCHEMA;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.metadata.OperatorNameUtil.mangleOperatorName;
import static io.trino.metadata.SignatureBinder.applyBoundVariables;
import static io.trino.operator.AnnotationEngineAssertions.assertDependencyCount;
import static io.trino.operator.AnnotationEngineAssertions.assertImplementationCount;
import static io.trino.operator.aggregation.AggregationFromAnnotationsParser.parseFunctionDefinitions;
import static io.trino.operator.aggregation.AggregationFromAnnotationsParser.toAccumulatorStateDetails;
import static io.trino.operator.aggregation.AggregationFunctionAdapter.AggregationParameterKind.BLOCK_INDEX;
import static io.trino.operator.aggregation.AggregationFunctionAdapter.AggregationParameterKind.BLOCK_INPUT_CHANNEL;
import static io.trino.operator.aggregation.AggregationFunctionAdapter.AggregationParameterKind.INPUT_CHANNEL;
import static io.trino.operator.aggregation.AggregationFunctionAdapter.AggregationParameterKind.STATE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.type.StandardTypes.BIGINT;
import static io.trino.spi.type.StandardTypes.DOUBLE;
import static io.trino.spi.type.TypeTemplates.numericVariable;
import static io.trino.spi.type.TypeTemplates.type;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypeDescriptors;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.type.TypeCalculation.parseNumericExpression;
import static java.lang.invoke.MethodType.methodType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestAnnotationEngineForAggregates
{
    private static final FunctionManager FUNCTION_MANAGER = createTestingFunctionManager();
    private static final FunctionDependencies NO_FUNCTION_DEPENDENCIES = new InternalFunctionDependencies(FUNCTION_MANAGER::getScalarFunctionImplementation, ImmutableMap.of(), ImmutableSet.of());

    @AggregationFunction("simple_exact_aggregate")
    @Description("Simple exact aggregate description")
    public static final class ExactAggregationFunction
    {
        @InputFunction
        public static void input(@AggregationState NullableDoubleState state, @SqlType(DOUBLE) double value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(@AggregationState NullableDoubleState combine1, @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction(DOUBLE)
        public static void output(@AggregationState NullableDoubleState state, BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testSimpleExactAggregationParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DoubleType.DOUBLE)
                .argumentType(DoubleType.DOUBLE)
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(ExactAggregationFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple exact aggregate description");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();
        assertImplementationCount(implementations, 1, 0, 0);
        ParametricAggregationImplementation implementation = getOnlyElement(implementations.getExactImplementations().values());
        assertThat(implementation.getDefinitionClass()).isEqualTo(ExactAggregationFunction.class);
        assertDependencyCount(implementation, 0, 0, 0);
        assertThat(implementation.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction("simple_exact_aggregate", DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("name_without_sqltype_aggregate")
    @Description("@Name on a non-@SqlType parameter is rejected")
    public static final class NameWithoutSqlType
    {
        @InputFunction
        public static void input(
                @Name("state") @AggregationState NullableDoubleState state,
                @SqlType(DOUBLE) double value)
        {
            // noop this is only for annotation testing purposes
        }

        @CombineFunction
        public static void combine(@AggregationState NullableDoubleState combine1, @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing purposes
        }

        @OutputFunction(DOUBLE)
        public static void output(@AggregationState NullableDoubleState state, BlockBuilder out)
        {
            // noop this is only for annotation testing purposes
        }
    }

    @Test
    public void testNameAnnotationOnNonSqlTypeParameter()
    {
        assertThatThrownBy(() -> parseFunctionDefinitions(NameWithoutSqlType.class))
                .hasMessageMatching("Method .* has @Name on a parameter without @SqlType");
    }

    @AccumulatorStateMetadata(serializedType = BIGINT)
    public interface UnsupportedMethodState
            extends AccumulatorState
    {
        long getValue();

        void setValue(long value);

        void add(long value);
    }

    @AccumulatorStateMetadata(serializedType = BIGINT)
    public interface UnsupportedFieldState
            extends AccumulatorState
    {
        Object getValue();

        void setValue(Object value);
    }

    @AccumulatorStateMetadata(stateSerializerClass = NullableLongStateSerializer.class, serializedType = BIGINT)
    public interface UnsupportedMethodStateWithSerializer
            extends UnsupportedMethodState {}

    @Test
    public void testUnsupportedStateFailsParse()
    {
        assertThatThrownBy(() -> toAccumulatorStateDetails(UnsupportedMethodState.class, ImmutableList.of()))
                .hasMessage("Cannot generate implementation for method: add");
        assertThatThrownBy(() -> toAccumulatorStateDetails(UnsupportedFieldState.class, ImmutableList.of()))
                .hasMessage("Unsupported type: class java.lang.Object");
        assertThatThrownBy(() -> toAccumulatorStateDetails(UnsupportedMethodStateWithSerializer.class, ImmutableList.of()))
                .hasMessage("Cannot generate implementation for method: add");
    }

    @AggregationFunction("input_parameters_wrong_order")
    @Description("AggregationState must be the first input parameter")
    public static final class InputParametersWrongOrder
    {
        @InputFunction
        public static void input(@SqlType(DOUBLE) double value, @AggregationState NullableDoubleState state)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(@AggregationState NullableDoubleState combine1, @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction(DOUBLE)
        public static void output(@AggregationState NullableDoubleState state, BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testInputParameterOrderEnforced()
    {
        assertThatThrownBy(() -> parseFunctionDefinitions(InputParametersWrongOrder.class))
                .hasMessage("Expected input function non-dependency parameters to begin with state types [NullableDoubleState]: " +
                        "public static void io.trino.operator.TestAnnotationEngineForAggregates$InputParametersWrongOrder.input(double,io.trino.operator.aggregation.state.NullableDoubleState)");
    }

    @AggregationFunction("output_parameters_wrong_order")
    @Description("AggregationState must be the first output parameter")
    public static final class OutputParametersWrongOrder
    {
        @InputFunction
        public static void input(@AggregationState NullableDoubleState state, @SqlType(DOUBLE) double value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(@AggregationState NullableDoubleState combine1, @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction(DOUBLE)
        public static void output(BlockBuilder out, @AggregationState NullableDoubleState state)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testOutputParameterOrderEnforced()
    {
        assertThatThrownBy(() -> parseFunctionDefinitions(OutputParametersWrongOrder.class))
                .hasMessage("Expected output function non-dependency parameters to be [NullableDoubleState, BlockBuilder]: " +
                        "public static void io.trino.operator.TestAnnotationEngineForAggregates$OutputParametersWrongOrder.output(io.trino.spi.block.BlockBuilder,io.trino.operator.aggregation.state.NullableDoubleState)");
    }

    @AggregationFunction("no_aggregation_state_aggregate")
    @Description("Aggregate with no @AggregationState annotations")
    public static final class NotAnnotatedAggregateStateAggregationFunction
    {
        @InputFunction
        public static void input(NullableDoubleState state, @SqlType(DOUBLE) double value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(NullableDoubleState combine1, NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction(DOUBLE)
        public static void output(NullableDoubleState state, BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testNotAnnotatedAggregateStateAggregationParse()
    {
        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(NotAnnotatedAggregateStateAggregationFunction.class));

        ParametricAggregationImplementation implementation = getOnlyElement(aggregation.getImplementations().getExactImplementations().values());
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction(value = "custom_decomposable_aggregate", decomposable = false)
    @Description("Aggregate with Decomposable=false")
    public static final class NotDecomposableAggregationFunction
    {
        @InputFunction
        public static void input(
                @AggregationState NullableDoubleState state,
                @SqlType(DOUBLE) double value)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction(DOUBLE)
        public static void output(
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testNotDecomposableAggregationParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DoubleType.DOUBLE)
                .argumentType(DoubleType.DOUBLE)
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(NotDecomposableAggregationFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Aggregate with Decomposable=false");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("simple_generic_implementations")
    @Description("Simple aggregate with two generic implementations")
    public static final class GenericAggregationFunction
    {
        @InputFunction
        @TypeParameter("T")
        public static void input(
                @AggregationState NullableLongState state,
                @SqlType("T") double value)
        {
            // noop this is only for annotation testing puproses
        }

        @InputFunction
        @TypeParameter("T")
        public static void input(
                @AggregationState NullableLongState state,
                @SqlType("T") long value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState NullableLongState state,
                @AggregationState NullableLongState otherState)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("T")
        public static void output(
                @AggregationState NullableLongState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testSimpleGenericAggregationFunctionParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T")
                .returnType(typeVariable("T"))
                .argumentType(typeVariable("T"))
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(GenericAggregationFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple aggregate with two generic implementations");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        assertThat(aggregation.getStateDetails()).isEqualTo(ImmutableList.of(toAccumulatorStateDetails(NullableLongState.class, ImmutableList.of())));
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();
        assertImplementationCount(implementations, 0, 0, 2);
        ParametricAggregationImplementation implementationDouble = implementations.getGenericImplementations().stream()
                .filter(impl -> impl.getInputFunction().type().equals(methodType(void.class, NullableLongState.class, double.class)))
                .collect(onlyElement());
        assertThat(implementationDouble.getDefinitionClass()).isEqualTo(GenericAggregationFunction.class);
        assertDependencyCount(implementationDouble, 0, 0, 0);
        assertThat(implementationDouble.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementationDouble.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        ParametricAggregationImplementation implementationLong = implementations.getGenericImplementations().stream()
                .filter(impl -> impl.getInputFunction().type().equals(methodType(void.class, NullableLongState.class, long.class)))
                .collect(onlyElement());
        assertThat(implementationLong.getDefinitionClass()).isEqualTo(GenericAggregationFunction.class);
        assertDependencyCount(implementationLong, 0, 0, 0);
        assertThat(implementationLong.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementationLong.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("block_input_aggregate")
    @Description("Simple aggregate with @BlockPosition usage")
    public static final class BlockInputAggregationFunction
    {
        @InputFunction
        public static void input(
                @AggregationState NullableDoubleState state,
                @BlockPosition @SqlType(DOUBLE) ValueBlock value,
                @BlockIndex int id)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState NullableDoubleState combine1,
                @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction(DOUBLE)
        public static void output(
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testSimpleBlockInputAggregationParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DoubleType.DOUBLE)
                .argumentType(DoubleType.DOUBLE)
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(BlockInputAggregationFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple aggregate with @BlockPosition usage");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();
        assertImplementationCount(implementations, 1, 0, 0);
        ParametricAggregationImplementation implementation = getOnlyElement(implementations.getExactImplementations().values());
        assertThat(implementation.getDefinitionClass()).isEqualTo(BlockInputAggregationFunction.class);
        assertDependencyCount(implementation, 0, 0, 0);
        assertThat(implementation.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, BLOCK_INPUT_CHANNEL, BLOCK_INDEX));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("implicit_specialized_aggregate")
    @Description("Simple implicit specialized aggregate")
    public static final class ImplicitSpecializedAggregationFunction
    {
        @InputFunction
        @TypeParameter("T")
        public static void input(
                @AggregationState NullableDoubleState state,
                @SqlType("array(T)") Block arrayBlock,
                @SqlType("T") double additionalValue)
        {
            // noop this is only for annotation testing puproses
        }

        @InputFunction
        @TypeParameter("T")
        public static void input(
                @AggregationState NullableLongState state,
                @SqlType("array(T)") Block arrayBlock,
                @SqlType("T") long additionalValue)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState NullableLongState state,
                @AggregationState NullableLongState otherState)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState NullableDoubleState state,
                @AggregationState NullableDoubleState otherState)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("T")
        public static void output(
                @AggregationState NullableLongState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("T")
        public static void output(
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    @Disabled // TODO this is not yet supported
    public void testSimpleImplicitSpecializedAggregationParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T")
                .returnType(typeVariable("T"))
                .argumentType(TypeTemplates.arrayType(typeVariable("T")))
                .argumentType(typeVariable("T"))
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(ImplicitSpecializedAggregationFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple implicit specialized aggregate");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();
        assertImplementationCount(implementations, 0, 0, 2);

        ParametricAggregationImplementation implementation1 = getOnlyElement(implementations.getSpecializedImplementations());
        assertThat(implementation1.hasSpecializedTypeParameters()).isTrue();
        assertThat(implementation1.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation1.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL, INPUT_CHANNEL));

        ParametricAggregationImplementation implementation2 = implementations.getSpecializedImplementations().get(1);
        assertThat(implementation2.hasSpecializedTypeParameters()).isTrue();
        assertThat(implementation2.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation2.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(new ArrayType(DoubleType.DOUBLE)));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("explicit_specialized_aggregate")
    @Description("Simple explicit specialized aggregate")
    public static final class ExplicitSpecializedAggregationFunction
    {
        @InputFunction
        @TypeParameterSpecialization(name = "T", nativeContainerType = double.class)
        @TypeParameter("T")
        public static void input(
                @AggregationState NullableDoubleState state,
                @SqlType("array(T)") Block arrayBlock)
        {
            // noop this is only for annotation testing puproses
        }

        @InputFunction
        @TypeParameter("T")
        public static void input(
                @AggregationState NullableLongState state,
                @SqlType("array(T)") Block arrayBlock)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState NullableLongState state,
                @AggregationState NullableLongState otherState)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState NullableDoubleState state,
                @AggregationState NullableDoubleState otherState)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("T")
        public static void output(
                @AggregationState NullableLongState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("T")
        public static void output(
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    @Disabled // TODO this is not yet supported
    public void testSimpleExplicitSpecializedAggregationParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T")
                .returnType(typeVariable("T"))
                .argumentType(TypeTemplates.arrayType(typeVariable("T")))
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(ExplicitSpecializedAggregationFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple explicit specialized aggregate");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();
        assertImplementationCount(implementations, 0, 1, 1);
        ParametricAggregationImplementation implementation1 = implementations.getSpecializedImplementations().get(0);
        assertThat(implementation1.hasSpecializedTypeParameters()).isTrue();
        assertThat(implementation1.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation1.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        ParametricAggregationImplementation implementation2 = implementations.getSpecializedImplementations().get(1);
        assertThat(implementation2.hasSpecializedTypeParameters()).isTrue();
        assertThat(implementation2.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation2.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(new ArrayType(DoubleType.DOUBLE)));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("multi_output_aggregate")
    @Description("Simple multi output function aggregate generic description")
    public static final class MultiOutputAggregationFunction
    {
        @InputFunction
        public static void input(
                @AggregationState NullableDoubleState state,
                @SqlType(DOUBLE) double value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState NullableDoubleState combine1,
                @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @AggregationFunction("multi_output_aggregate_1")
        @Description("Simple multi output function aggregate specialized description")
        @OutputFunction(DOUBLE)
        public static void output1(
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }

        @AggregationFunction("multi_output_aggregate_2")
        @OutputFunction(DOUBLE)
        public static void output2(
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testMultiOutputAggregationParse()
    {
        Signature expectedSignature1 = Signature.builder()
                .returnType(DoubleType.DOUBLE)
                .argumentType(DoubleType.DOUBLE)
                .build();

        Signature expectedSignature2 = Signature.builder()
                .returnType(DoubleType.DOUBLE)
                .argumentType(DoubleType.DOUBLE)
                .build();

        List<ParametricAggregation> aggregations = parseFunctionDefinitions(MultiOutputAggregationFunction.class);
        assertThat(aggregations).hasSize(2);

        ParametricAggregation aggregation1 = aggregations.stream().filter(aggregate -> aggregate.getFunctionMetadata().getCanonicalName().equals("multi_output_aggregate_1")).collect(onlyElement());
        assertThat(aggregation1.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature1);
        assertThat(aggregation1.getFunctionMetadata().getDescription()).isEqualTo("Simple multi output function aggregate specialized description");

        ParametricAggregation aggregation2 = aggregations.stream().filter(aggregate -> aggregate.getFunctionMetadata().getCanonicalName().equals("multi_output_aggregate_2")).collect(onlyElement());
        assertThat(aggregation2.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature2);
        assertThat(aggregation2.getFunctionMetadata().getDescription()).isEqualTo("Simple multi output function aggregate generic description");

        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations1 = aggregation1.getImplementations();
        assertImplementationCount(implementations1, 1, 0, 0);

        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations2 = aggregation2.getImplementations();
        assertImplementationCount(implementations2, 1, 0, 0);

        ParametricAggregationImplementation implementation = getOnlyElement(implementations1.getExactImplementations().values());
        assertThat(implementation.getDefinitionClass()).isEqualTo(MultiOutputAggregationFunction.class);
        assertDependencyCount(implementation, 0, 0, 0);
        assertThat(implementation.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation1.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        AggregationFunctionMetadata aggregationMetadata = aggregation1.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation1.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("inject_operator_aggregate")
    @Description("Simple aggregate with operator injected")
    public static final class InjectOperatorAggregateFunction
    {
        @InputFunction
        public static void input(
                @OperatorDependency(
                        operator = LESS_THAN,
                        argumentTypes = {DOUBLE, DOUBLE},
                        convention = @Convention(arguments = {NEVER_NULL, NEVER_NULL}, result = FAIL_ON_NULL))
                MethodHandle methodHandle,
                @AggregationState NullableDoubleState state,
                @SqlType(DOUBLE) double value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @OperatorDependency(
                        operator = LESS_THAN,
                        argumentTypes = {DOUBLE, DOUBLE},
                        convention = @Convention(arguments = {NEVER_NULL, NEVER_NULL}, result = FAIL_ON_NULL))
                MethodHandle methodHandle,
                @AggregationState NullableDoubleState combine1,
                @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction(DOUBLE)
        public static void output(
                @OperatorDependency(
                        operator = LESS_THAN,
                        argumentTypes = {DOUBLE, DOUBLE},
                        convention = @Convention(arguments = {NEVER_NULL, NEVER_NULL}, result = FAIL_ON_NULL))
                MethodHandle methodHandle,
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testInjectOperatorAggregateParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DoubleType.DOUBLE)
                .argumentType(DoubleType.DOUBLE)
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(InjectOperatorAggregateFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple aggregate with operator injected");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();

        ParametricAggregationImplementation implementation = getOnlyElement(implementations.getExactImplementations().values());
        assertThat(implementation.getDefinitionClass()).isEqualTo(InjectOperatorAggregateFunction.class);
        assertDependencyCount(implementation, 1, 1, 1);

        assertThat(getOnlyElement(implementation.getInputDependencies())).isInstanceOf(OperatorImplementationDependency.class);
        assertThat(getOnlyElement(implementation.getCombineDependencies())).isInstanceOf(OperatorImplementationDependency.class);
        assertThat(getOnlyElement(implementation.getOutputDependencies())).isInstanceOf(OperatorImplementationDependency.class);

        assertThat(implementation.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        specializeAggregationFunction(boundSignature, aggregation);
    }

    @AggregationFunction("inject_type_aggregate")
    @Description("Simple aggregate with type injected")
    public static final class InjectTypeAggregateFunction
    {
        @InputFunction
        @TypeParameter("T")
        public static void input(
                @TypeParameter("T") Type type,
                @AggregationState NullableDoubleState state,
                @SqlType("T") double value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @TypeParameter("T") Type type,
                @AggregationState NullableDoubleState combine1,
                @AggregationState NullableDoubleState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("T")
        public static void output(
                @TypeParameter("T") Type type,
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testInjectTypeAggregateParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T")
                .returnType(typeVariable("T"))
                .argumentType(typeVariable("T"))
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(InjectTypeAggregateFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple aggregate with type injected");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();

        ParametricAggregationImplementation implementation = getOnlyElement(implementations.getGenericImplementations());
        assertThat(implementation.getDefinitionClass()).isEqualTo(InjectTypeAggregateFunction.class);
        assertDependencyCount(implementation, 1, 1, 1);

        assertThat(getOnlyElement(implementation.getInputDependencies())).isInstanceOf(TypeImplementationDependency.class);
        assertThat(getOnlyElement(implementation.getCombineDependencies())).isInstanceOf(TypeImplementationDependency.class);
        assertThat(getOnlyElement(implementation.getOutputDependencies())).isInstanceOf(TypeImplementationDependency.class);

        assertThat(implementation.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE));
        specializeAggregationFunction(boundSignature, aggregation);
    }

    @AggregationFunction("inject_literal_aggregate")
    @Description("Simple aggregate with type literal")
    public static final class InjectLiteralAggregateFunction
    {
        @InputFunction
        @LiteralParameters("x")
        public static void input(
                @LiteralParameter("x") long varcharSize,
                @AggregationState LongState state,
                @SqlType("varchar(x)") Slice slice)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @LiteralParameter("x") long varcharSize,
                @AggregationState LongState combine1,
                @AggregationState LongState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("varchar(x)")
        public static void output(
                @LiteralParameter("x") long varcharSize,
                @AggregationState LongState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testInjectLiteralAggregateParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(type("varchar", numericVariable("x")))
                .argumentType(type("varchar", numericVariable("x")))
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(InjectLiteralAggregateFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple aggregate with type literal");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();

        assertThat(implementations.getGenericImplementations()).hasSize(1);
        ParametricAggregationImplementation implementation = getOnlyElement(implementations.getGenericImplementations());
        assertThat(implementation.getDefinitionClass()).isEqualTo(InjectLiteralAggregateFunction.class);
        assertDependencyCount(implementation, 1, 1, 1);

        assertThat(getOnlyElement(implementation.getInputDependencies())).isInstanceOf(LiteralImplementationDependency.class);
        assertThat(getOnlyElement(implementation.getCombineDependencies())).isInstanceOf(LiteralImplementationDependency.class);
        assertThat(getOnlyElement(implementation.getOutputDependencies())).isInstanceOf(LiteralImplementationDependency.class);

        assertThat(implementation.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), createVarcharType(17), ImmutableList.of(createVarcharType(17)));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("parametric_aggregate_long_constraint")
    @Description("Parametric aggregate with parametric type returned")
    public static final class LongConstraintAggregateFunction
    {
        @InputFunction
        @LiteralParameters({"x", "y", "z"})
        @Constraint(variable = "z", expression = "x + y")
        public static void input(
                @AggregationState LongState state,
                @SqlType("varchar(x)") Slice slice1,
                @SqlType("varchar(y)") Slice slice2)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @AggregationState LongState combine1,
                @AggregationState LongState combine2)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("varchar(z)")
        public static void output(
                @AggregationState LongState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testLongConstraintAggregateFunctionParse()
    {
        Signature expectedSignature = Signature.builder()
                .numericVariable("z", parseNumericExpression("x + y"))
                .returnType(type("varchar", numericVariable("z")))
                .argumentType(type("varchar", numericVariable("x")))
                .argumentType(type("varchar", numericVariable("y")))
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(LongConstraintAggregateFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Parametric aggregate with parametric type returned");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();

        ParametricAggregationImplementation implementation = getOnlyElement(implementations.getGenericImplementations());
        assertThat(implementation.getDefinitionClass()).isEqualTo(LongConstraintAggregateFunction.class);
        assertDependencyCount(implementation, 0, 0, 0);

        assertThat(implementation.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementation.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), createVarcharType(30), ImmutableList.of(createVarcharType(17), createVarcharType(13)));
        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        aggregation.specialize(boundSignature, NO_FUNCTION_DEPENDENCIES);
    }

    @AggregationFunction("fixed_type_parameter_injection")
    @Description("Simple aggregate with fixed parameter type injected")
    public static final class FixedTypeParameterInjectionAggregateFunction
    {
        @InputFunction
        public static void input(
                @TypeParameter("ROW(ARRAY(BIGINT),ROW(ROW(CHAR)),BIGINT,MAP(BIGINT,CHAR))") Type type,
                @AggregationState NullableDoubleState state,
                @SqlType("double") double value)
        {
            // noop this is only for annotation testing puproses
        }

        @CombineFunction
        public static void combine(
                @TypeParameter("ROW(ARRAY(BIGINT),ROW(ROW(CHAR)),BIGINT,MAP(BIGINT,CHAR))") Type type,
                @AggregationState NullableDoubleState state,
                @AggregationState NullableDoubleState otherState)
        {
            // noop this is only for annotation testing puproses
        }

        @OutputFunction("double")
        public static void output(
                @TypeParameter("ROW(ARRAY(BIGINT),ROW(ROW(CHAR)),BIGINT,MAP(BIGINT,CHAR))") Type type,
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing puproses
        }
    }

    @Test
    public void testFixedTypeParameterInjectionAggregateFunctionParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DoubleType.DOUBLE.getTypeDescriptor())
                .argumentType(DoubleType.DOUBLE.getTypeDescriptor())
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(FixedTypeParameterInjectionAggregateFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple aggregate with fixed parameter type injected");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        assertThat(aggregation.getStateDetails()).isEqualTo(ImmutableList.of(toAccumulatorStateDetails(NullableDoubleState.class, ImmutableList.of())));
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();
        assertImplementationCount(implementations, 1, 0, 0);
        ParametricAggregationImplementation implementationDouble = implementations.getExactImplementations().get(expectedSignature);
        assertThat(implementationDouble.getDefinitionClass()).isEqualTo(FixedTypeParameterInjectionAggregateFunction.class);
        assertDependencyCount(implementationDouble, 1, 1, 1);
        assertThat(implementationDouble.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementationDouble.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL));
    }

    @AggregationFunction("partially_fixed_type_parameter_injection")
    @Description("Simple aggregate with fixed parameter type injected")
    public static final class PartiallyFixedTypeParameterInjectionAggregateFunction
    {
        @InputFunction
        @TypeParameter("T1")
        @TypeParameter("T2")
        public static void input(
                @TypeParameter("ROW(ARRAY(T1),ROW(ROW(T2)),CHAR)") Type type,
                @AggregationState NullableDoubleState state,
                @SqlType("T1") double x,
                @SqlType("T2") double y)
        {
            // noop this is only for annotation testing purposes
        }

        @CombineFunction
        @TypeParameter("T1")
        @TypeParameter("T2")
        public static void combine(
                @TypeParameter("ROW(ARRAY(T1),ROW(ROW(T2)),CHAR)") Type type,
                @AggregationState NullableDoubleState state,
                @AggregationState NullableDoubleState otherState)
        {
            // noop this is only for annotation testing purposes
        }

        @OutputFunction("double")
        @TypeParameter("T1")
        @TypeParameter("T2")
        public static void output(
                @TypeParameter("ROW(ARRAY(T1),ROW(ROW(T2)),CHAR)") Type type,
                @AggregationState NullableDoubleState state,
                BlockBuilder out)
        {
            // noop this is only for annotation testing purposes
        }
    }

    @Test
    public void testPartiallyFixedTypeParameterInjectionAggregateFunctionParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T1")
                .typeVariable("T2")
                .returnType(DoubleType.DOUBLE)
                .argumentType(typeVariable("T1"))
                .argumentType(typeVariable("T2"))
                .build();

        ParametricAggregation aggregation = getOnlyElement(parseFunctionDefinitions(PartiallyFixedTypeParameterInjectionAggregateFunction.class));
        assertThat(aggregation.getFunctionMetadata().getDescription()).isEqualTo("Simple aggregate with fixed parameter type injected");
        assertThat(aggregation.getFunctionMetadata().isDeterministic()).isTrue();
        assertThat(aggregation.getFunctionMetadata().getSignature()).isEqualTo(expectedSignature);
        assertThat(aggregation.getStateDetails()).isEqualTo(ImmutableList.of(toAccumulatorStateDetails(NullableDoubleState.class, ImmutableList.of())));
        ParametricImplementationsGroup<ParametricAggregationImplementation> implementations = aggregation.getImplementations();
        assertImplementationCount(implementations, 0, 0, 1);
        ParametricAggregationImplementation implementationDouble = getOnlyElement(implementations.getGenericImplementations());
        assertThat(implementationDouble.getDefinitionClass()).isEqualTo(PartiallyFixedTypeParameterInjectionAggregateFunction.class);
        assertDependencyCount(implementationDouble, 1, 1, 1);
        assertThat(implementationDouble.hasSpecializedTypeParameters()).isFalse();
        assertThat(implementationDouble.getInputParameterKinds()).isEqualTo(ImmutableList.of(STATE, INPUT_CHANNEL, INPUT_CHANNEL));

        BoundSignature boundSignature = builtinFunction(aggregation.getFunctionMetadata().getCanonicalName(), DoubleType.DOUBLE, ImmutableList.of(DoubleType.DOUBLE, DoubleType.DOUBLE));
        specializeAggregationFunction(boundSignature, aggregation);
    }

    @AggregationFunction
    @Description("Aggregation output function with alias")
    public static final class AggregationOutputFunctionWithAlias
    {
        @InputFunction
        public static void input(@AggregationState VarianceState state, @SqlType(StandardTypes.DOUBLE) double value)
        {
            // noop this is only for annotation testing purposes
        }

        @CombineFunction
        public static void combine(@AggregationState VarianceState state, @AggregationState VarianceState otherState)
        {
            // noop this is only for annotation testing purposes
        }

        @AggregationFunction(value = "aggregation_output", alias = {"aggregation_output_alias_1", "aggregation_output_alias_2"})
        @OutputFunction(StandardTypes.DOUBLE)
        public static void output(@AggregationState VarianceState state, BlockBuilder out)
        {
            // noop this is only for annotation testing purposes
        }
    }

    @AggregationFunction(value = "aggregation", alias = {"aggregation_alias_1", "aggregation_alias_2"})
    @Description("Aggregation function with alias")
    public static final class AggregationFunctionWithAlias
    {
        @InputFunction
        public static void input(@AggregationState TriStateBooleanState state, @SqlType(StandardTypes.BOOLEAN) boolean value)
        {
            // noop this is only for annotation testing purposes
        }

        @CombineFunction
        public static void combine(@AggregationState TriStateBooleanState state, @AggregationState TriStateBooleanState otherState)
        {
            // noop this is only for annotation testing purposes
        }

        @OutputFunction(StandardTypes.BOOLEAN)
        public static void output(@AggregationState TriStateBooleanState state, BlockBuilder out)
        {
            // noop this is only for annotation testing purposes
        }
    }

    @Test
    public void testAggregateFunctionGetCanonicalName()
    {
        List<ParametricAggregation> aggregationFunctions = parseFunctionDefinitions(AggregationOutputFunctionWithAlias.class);
        assertThat(aggregationFunctions).hasSize(1);
        ParametricAggregation aggregation = getOnlyElement(aggregationFunctions);
        assertThat(aggregation.getFunctionMetadata().getCanonicalName()).isEqualTo("aggregation_output");
        assertThat(aggregation.getFunctionMetadata().getNames()).containsExactlyInAnyOrder("aggregation_output", "aggregation_output_alias_1", "aggregation_output_alias_2");

        aggregationFunctions = parseFunctionDefinitions(AggregationFunctionWithAlias.class);
        assertThat(aggregationFunctions).hasSize(1);
        aggregation = getOnlyElement(aggregationFunctions);
        assertThat(aggregation.getFunctionMetadata().getCanonicalName()).isEqualTo("aggregation");
        assertThat(aggregation.getFunctionMetadata().getNames()).containsExactlyInAnyOrder("aggregation", "aggregation_alias_1", "aggregation_alias_2");
    }

    private static void specializeAggregationFunction(BoundSignature boundSignature, SqlAggregationFunction aggregation)
    {
        FunctionMetadata functionMetadata = aggregation.getFunctionMetadata();
        FunctionBinding functionBinding = MetadataManager.toFunctionBinding(functionMetadata.getFunctionId(), boundSignature, functionMetadata.getSignature());

        AggregationFunctionMetadata aggregationMetadata = aggregation.getAggregationMetadata();
        assertThat(aggregationMetadata.isOrderSensitive()).isFalse();
        assertThat(aggregationMetadata.getIntermediateTypes()).isNotEmpty();
        FunctionDependencyDeclaration dependencyDeclaration = aggregation.getFunctionDependencies(boundSignature);

        ImmutableMap.Builder<TypeDescriptor, Type> typeDependencies = ImmutableMap.builder();
        for (TypeTemplate typeTemplate : dependencyDeclaration.getTypeDependencies()) {
            TypeDescriptor typeDescriptor = applyBoundVariables(typeTemplate, functionBinding.variables());
            typeDependencies.put(typeDescriptor, PLANNER_CONTEXT.getTypeManager().getType(typeDescriptor));
        }

        ImmutableSet.Builder<ResolvedFunction> functionDependencies = ImmutableSet.builder();
        dependencyDeclaration.getOperatorDependencies().stream()
                .map(TestAnnotationEngineForAggregates::resolveDependency)
                .forEach(functionDependencies::add);
        dependencyDeclaration.getFunctionDependencies().stream()
                .map(TestAnnotationEngineForAggregates::resolveDependency)
                .forEach(functionDependencies::add);

        aggregation.specialize(boundSignature, new InternalFunctionDependencies(FUNCTION_MANAGER::getScalarFunctionImplementation, typeDependencies.buildOrThrow(), functionDependencies.build()));
    }

    private static ResolvedFunction resolveDependency(FunctionDependencyDeclaration.OperatorDependency dependency)
    {
        QualifiedName name = QualifiedName.of(GlobalSystemConnector.NAME, BUILTIN_SCHEMA, mangleOperatorName(dependency.getOperatorType()));
        return PLANNER_CONTEXT.getFunctionResolver().resolveFunction(TEST_SESSION, name, fromTypeDescriptors(toTypeDescriptors(dependency.getArgumentTypes())), new AllowAllAccessControl());
    }

    private static ResolvedFunction resolveDependency(FunctionDependencyDeclaration.FunctionDependency dependency)
    {
        QualifiedName name = QualifiedName.of(dependency.getName().catalogName(), dependency.getName().schemaName(), dependency.getName().functionName());
        return PLANNER_CONTEXT.getFunctionResolver().resolveFunction(TEST_SESSION, name, fromTypeDescriptors(toTypeDescriptors(dependency.getArgumentTypes())), new AllowAllAccessControl());
    }

    private static List<TypeDescriptor> toTypeDescriptors(List<TypeTemplate> templates)
    {
        return templates.stream()
                .map(TestAnnotationEngineForAggregates::toTypeDescriptor)
                .collect(toImmutableList());
    }

    private static TypeDescriptor toTypeDescriptor(TypeTemplate template)
    {
        return switch (template) {
            case TypeTemplate.TypeVariable(String name) -> new TypeDescriptor(name);
            case TypeTemplate.TypeApplication(String base, List<TemplateParameter> parameters) -> new TypeDescriptor(
                    base,
                    parameters.stream()
                            .map(parameter -> switch (parameter) {
                                case TemplateParameter.TypeArgument(var name, var type) -> io.trino.spi.type.TypeParameter.typeParameter(name, toTypeDescriptor(type));
                                case TemplateParameter.NumericArgument(NumericExpression value) -> io.trino.spi.type.TypeParameter.numericParameter(((NumericExpression.Literal) value).value());
                            })
                            .collect(toImmutableList()));
        };
    }

    private static BoundSignature builtinFunction(String name, Type returnType, List<Type> argumentTypes)
    {
        return new BoundSignature(builtinFunctionName(name), returnType, argumentTypes);
    }
}
