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
import io.trino.metadata.FunctionManager;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.InternalFunctionDependencies;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.annotations.ImplementationDependency;
import io.trino.operator.annotations.LiteralImplementationDependency;
import io.trino.operator.annotations.TypeImplementationDependency;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.ParametricScalar;
import io.trino.operator.scalar.annotations.ParametricScalarImplementation.ParametricScalarImplementationChoice;
import io.trino.operator.scalar.annotations.ScalarFromAnnotationsParser;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.IsNull;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.Name;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.StaticMethod;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.function.TypeParameterSpecialization;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeTemplates;
import io.trino.spi.type.UuidType;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.metadata.FunctionManager.createTestingFunctionManager;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.AnnotationEngineAssertions.assertImplementationCount;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TypeDescriptor.arrayType;
import static io.trino.spi.type.TypeTemplates.numericVariable;
import static io.trino.spi.type.TypeTemplates.type;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestAnnotationEngineForScalars
{
    private static final FunctionManager FUNCTION_MANAGER = createTestingFunctionManager();

    @ScalarFunction("single_implementation_parametric_scalar")
    @Description("Simple scalar with single implementation based on class")
    public static final class SingleImplementationScalarFunction
    {
        @SqlType(StandardTypes.DOUBLE)
        public static double fun(@SqlType(StandardTypes.DOUBLE) double v)
        {
            return v;
        }
    }

    @Test
    public void testSingleImplementationScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DOUBLE)
                .argumentType(DOUBLE)
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(SingleImplementationScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Simple scalar with single implementation based on class");
        assertThat(functionMetadata.getFunctionNullability().isArgumentNullable(0)).isFalse();

        assertImplementationCount(scalar, 1, 0, 0);

        BoundSignature boundSignature = new BoundSignature(builtinFunctionName("single_implementation_parametric_scalar"), DOUBLE, ImmutableList.of(DOUBLE));
        ChoicesSpecializedSqlScalarFunction specialized = (ChoicesSpecializedSqlScalarFunction) scalar.specialize(
                boundSignature,
                new InternalFunctionDependencies(FUNCTION_MANAGER::getScalarFunctionImplementation, ImmutableMap.of(), ImmutableSet.of()));
        assertThat(getOnlyElement(specialized.getChoices()).getInstanceFactory()).isEmpty();
    }

    @ScalarFunction(value = "hidden_scalar_function", hidden = true)
    @Description("Simple scalar with hidden property set")
    public static final class HiddenScalarFunction
    {
        @SqlType(StandardTypes.DOUBLE)
        public static double fun(@SqlType(StandardTypes.DOUBLE) double v)
        {
            return v;
        }
    }

    @Test
    public void testHiddenScalarParse()
    {
        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(HiddenScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isTrue();
    }

    @ScalarFunction(value = "non_deterministic_scalar_function", deterministic = false)
    @Description("Simple scalar with deterministic property reset")
    public static final class NonDeterministicScalarFunction
    {
        @SqlType(StandardTypes.DOUBLE)
        public static double fun(@SqlType(StandardTypes.DOUBLE) double v)
        {
            return v;
        }
    }

    @Test
    public void testNonDeterministicScalarParse()
    {
        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(NonDeterministicScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.isDeterministic()).isFalse();
        assertThat(functionMetadata.isHidden()).isFalse();
    }

    @ScalarFunction("scalar_with_nullable")
    @Description("Simple scalar with nullable primitive")
    public static final class WithNullablePrimitiveArgScalarFunction
    {
        @SqlType(StandardTypes.DOUBLE)
        public static double fun(
                @SqlType(StandardTypes.DOUBLE) double v,
                @SqlType(StandardTypes.DOUBLE) double v2,
                @IsNull boolean v2isNull)
        {
            return v;
        }
    }

    @Test
    public void testWithNullablePrimitiveArgScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DOUBLE)
                .argumentType(DOUBLE)
                .argumentType(DOUBLE)
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(WithNullablePrimitiveArgScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Simple scalar with nullable primitive");
        assertThat(functionMetadata.getFunctionNullability().isArgumentNullable(0)).isFalse();
        assertThat(functionMetadata.getFunctionNullability().isArgumentNullable(1)).isTrue();

        BoundSignature boundSignature = new BoundSignature(builtinFunctionName("scalar_with_nullable"), DOUBLE, ImmutableList.of(DOUBLE, DOUBLE));
        ChoicesSpecializedSqlScalarFunction specialized = (ChoicesSpecializedSqlScalarFunction) scalar.specialize(
                boundSignature,
                new InternalFunctionDependencies(FUNCTION_MANAGER::getScalarFunctionImplementation, ImmutableMap.of(), ImmutableSet.of()));
        assertThat(getOnlyElement(specialized.getChoices()).getInstanceFactory()).isEmpty();
    }

    @ScalarFunction("scalar_with_nullable_complex")
    @Description("Simple scalar with nullable complex type")
    public static final class WithNullableComplexArgScalarFunction
    {
        @SqlType(StandardTypes.DOUBLE)
        public static double fun(
                @SqlType(StandardTypes.DOUBLE) double v,
                @SqlNullable @SqlType(StandardTypes.DOUBLE) Double v2)
        {
            return v;
        }
    }

    @Test
    public void testWithNullableComplexArgScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DOUBLE)
                .argumentType(DOUBLE)
                .argumentType(DOUBLE)
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(WithNullableComplexArgScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Simple scalar with nullable complex type");
        assertThat(functionMetadata.getFunctionNullability().isArgumentNullable(0)).isFalse();
        assertThat(functionMetadata.getFunctionNullability().isArgumentNullable(1)).isTrue();

        BoundSignature boundSignature = new BoundSignature(builtinFunctionName("scalar_with_nullable_complex"), DOUBLE, ImmutableList.of(DOUBLE, DOUBLE));
        ChoicesSpecializedSqlScalarFunction specialized = (ChoicesSpecializedSqlScalarFunction) scalar.specialize(
                boundSignature,
                new InternalFunctionDependencies(FUNCTION_MANAGER::getScalarFunctionImplementation, ImmutableMap.of(), ImmutableSet.of()));
        assertThat(getOnlyElement(specialized.getChoices()).getInstanceFactory()).isEmpty();
    }

    public static final class StaticMethodScalarFunction
    {
        @ScalarFunction("static_method_scalar")
        @Description("Simple scalar with single implementation based on method")
        @SqlType(StandardTypes.DOUBLE)
        public static double fun(@SqlType(StandardTypes.DOUBLE) double v)
        {
            return v;
        }
    }

    @Test
    public void testStaticMethodScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(DOUBLE)
                .argumentType(DOUBLE)
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinitions(StaticMethodScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Simple scalar with single implementation based on method");
    }

    public static final class MultiScalarFunction
    {
        @ScalarFunction("static_method_scalar_1")
        @Description("Simple scalar with single implementation based on method 1")
        @SqlType(StandardTypes.DOUBLE)
        public static double fun1(@SqlType(StandardTypes.DOUBLE) double v)
        {
            return v;
        }

        @ScalarFunction(value = "static_method_scalar_2", hidden = true, deterministic = false)
        @Description("Simple scalar with single implementation based on method 2")
        @SqlType(StandardTypes.BIGINT)
        public static long fun2(@SqlType(StandardTypes.BIGINT) long v)
        {
            return v;
        }
    }

    @Test
    public void testMultiScalarParse()
    {
        Signature expectedSignature1 = Signature.builder()
                .returnType(DOUBLE)
                .argumentType(DOUBLE)
                .build();

        Signature expectedSignature2 = Signature.builder()
                .returnType(BIGINT)
                .argumentType(BIGINT)
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinitions(MultiScalarFunction.class);
        assertThat(functions).hasSize(2);
        ParametricScalar scalar1 = (ParametricScalar) functions.stream().filter(function -> function.getFunctionMetadata().getSignature().equals(expectedSignature1)).collect(onlyElement());
        ParametricScalar scalar2 = (ParametricScalar) functions.stream().filter(function -> function.getFunctionMetadata().getSignature().equals(expectedSignature2)).collect(onlyElement());

        assertImplementationCount(scalar1, 1, 0, 0);
        assertImplementationCount(scalar2, 1, 0, 0);

        FunctionMetadata functionMetadata1 = scalar1.getFunctionMetadata();
        assertThat(functionMetadata1.getSignature()).isEqualTo(expectedSignature1);
        assertThat(functionMetadata1.isDeterministic()).isTrue();
        assertThat(functionMetadata1.isHidden()).isFalse();
        assertThat(functionMetadata1.getDescription()).isEqualTo("Simple scalar with single implementation based on method 1");

        FunctionMetadata functionMetadata2 = scalar2.getFunctionMetadata();
        assertThat(functionMetadata2.getSignature()).isEqualTo(expectedSignature2);
        assertThat(functionMetadata2.isDeterministic()).isFalse();
        assertThat(functionMetadata2.isHidden()).isTrue();
        assertThat(functionMetadata2.getDescription()).isEqualTo("Simple scalar with single implementation based on method 2");
    }

    @ScalarFunction("parametric_scalar")
    @Description("Parametric scalar description")
    public static final class ParametricScalarFunction
    {
        @SqlType("T")
        @TypeParameter("T")
        public static double fun(@SqlType("T") double v)
        {
            return v;
        }

        @SqlType("T")
        @TypeParameter("T")
        public static long fun(@SqlType("T") long v)
        {
            return v;
        }
    }

    @Test
    public void testParametricScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T")
                .returnType(typeVariable("T"))
                .argumentType(typeVariable("T"))
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(ParametricScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);
        assertImplementationCount(scalar, 0, 2, 0);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Parametric scalar description");
    }

    @ScalarFunction("with_exact_scalar")
    @Description("Parametric scalar with exact and generic implementations")
    public static final class ComplexParametricScalarFunction
    {
        @SqlType(StandardTypes.BOOLEAN)
        @LiteralParameters("x")
        public static boolean fun1(@SqlType("array(varchar(x))") Block array)
        {
            return true;
        }

        @SqlType(StandardTypes.BOOLEAN)
        public static boolean fun2(@SqlType("array(varchar(17))") Block array)
        {
            return true;
        }
    }

    @Test
    public void testComplexParametricScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(BOOLEAN)
                .argumentType(TypeTemplates.arrayType(type("varchar", numericVariable("x"))))
                .build();

        Signature exactSignature = Signature.builder()
                .returnType(BOOLEAN)
                .argumentType(arrayType(createVarcharType(17).getTypeDescriptor()))
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(ComplexParametricScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar)getOnlyElement(functions);
        assertImplementationCount(scalar.getImplementations(), 1, 0, 1);
        assertThat(getOnlyElement(scalar.getImplementations().getExactImplementations().keySet())).isEqualTo(exactSignature);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Parametric scalar with exact and generic implementations");
    }

    @ScalarFunction("parametric_scalar_inject")
    @Description("Parametric scalar with literal injected")
    public static final class SimpleInjectionScalarFunction
    {
        @SqlType(StandardTypes.BIGINT)
        @LiteralParameters("x")
        public static long fun(
                @LiteralParameter("x") long literalParam,
                @SqlType("varchar(x)") Slice val)
        {
            return literalParam;
        }
    }

    @Test
    public void testSimpleInjectionScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(BIGINT)
                .argumentType(type("varchar", numericVariable("x")))
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(SimpleInjectionScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar)getOnlyElement(functions);
        assertImplementationCount(scalar, 0, 0, 1);
        List<ParametricScalarImplementationChoice> parametricScalarImplementationChoices = getOnlyElement(scalar.getImplementations().getGenericImplementations()).getChoices();
        List<ImplementationDependency> dependencies = getOnlyElement(parametricScalarImplementationChoices).getDependencies();
        assertThat(getOnlyElement(dependencies)).isInstanceOf(LiteralImplementationDependency.class);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Parametric scalar with literal injected");
    }

    @ScalarFunction("parametric_scalar_inject_short")
    public static final class ShortInjectionScalarFunction
    {
        @SqlType(StandardTypes.BIGINT)
        @LiteralParameters("x")
        public static long fun(
                @LiteralParameter("x") short literalParam,
                @SqlType("varchar(x)") Slice val)
        {
            return literalParam;
        }
    }

    @Test
    public void testShortInjectionScalarParse()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(ShortInjectionScalarFunction.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Literal parameter x must be long or int, but is short");
    }

    @ScalarFunction("parametric_scalar_inject_constructor")
    @Description("Parametric scalar with type injected though constructor")
    public static class ConstructorInjectionScalarFunction
    {
        @TypeParameter("T")
        public ConstructorInjectionScalarFunction(@TypeParameter("T") Type type) {}

        @SqlType(StandardTypes.BIGINT)
        @TypeParameter("T")
        public long fun(@SqlType("array(T)") Block val)
        {
            return 17L;
        }

        @SqlType(StandardTypes.BIGINT)
        public long funBigint(@SqlType("array(bigint)") Block val)
        {
            return 17L;
        }

        @SqlType(StandardTypes.BIGINT)
        public long funDouble(@SqlType("array(double)") Block val)
        {
            return 17L;
        }
    }

    @Test
    public void testConstructorInjectionScalarParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T")
                .returnType(BIGINT)
                .argumentType(TypeTemplates.arrayType(typeVariable("T")))
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(ConstructorInjectionScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(functions);
        assertImplementationCount(scalar, 2, 0, 1);
        List<ParametricScalarImplementationChoice> parametricScalarImplementationChoices = getOnlyElement(scalar.getImplementations().getGenericImplementations()).getChoices();
        List<ImplementationDependency> dependencies = getOnlyElement(parametricScalarImplementationChoices).getDependencies();
        assertThat(dependencies).isEmpty();
        List<ImplementationDependency> constructorDependencies = getOnlyElement(parametricScalarImplementationChoices).getConstructorDependencies();
        assertThat(getOnlyElement(constructorDependencies)).isInstanceOf(TypeImplementationDependency.class);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Parametric scalar with type injected though constructor");
    }

    @ScalarFunction("fixed_type_parameter_scalar_function")
    @Description("Parametric scalar that uses TypeParameter with fixed type")
    public static final class FixedTypeParameterScalarFunction
    {
        @SqlType(StandardTypes.BIGINT)
        public static long fun(
                @TypeParameter("ROW(ARRAY(BIGINT),ROW(ROW(CHAR)),BIGINT,MAP(BIGINT,CHAR))") Type type,
                @SqlType(StandardTypes.BIGINT) long value)
        {
            return value;
        }
    }

    @Test
    public void testFixedTypeParameterParse()
    {
        Signature expectedSignature = Signature.builder()
                .returnType(BIGINT)
                .argumentType(BIGINT)
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(FixedTypeParameterScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar)getOnlyElement(functions);
        assertImplementationCount(scalar, 1, 0, 0);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Parametric scalar that uses TypeParameter with fixed type");
    }

    @ScalarFunction("partially_fixed_type_parameter_scalar_function")
    @Description("Parametric scalar that uses TypeParameter with partially fixed type")
    public static final class PartiallyFixedTypeParameterScalarFunction
    {
        @SqlType(StandardTypes.BIGINT)
        @TypeParameter("T1")
        @TypeParameter("T2")
        public static long fun(
                @TypeParameter("ROW(ARRAY(T1),ROW(ROW(T2)),CHAR)") Type type,
                @SqlType(StandardTypes.BIGINT) long value)
        {
            return value;
        }
    }

    @Test
    public void testPartiallyFixedTypeParameterParse()
    {
        Signature expectedSignature = Signature.builder()
                .typeVariable("T1")
                .typeVariable("T2")
                .returnType(BIGINT)
                .argumentType(BIGINT)
                .build();

        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinition(PartiallyFixedTypeParameterScalarFunction.class);
        ParametricScalar scalar = (ParametricScalar)getOnlyElement(functions);
        assertImplementationCount(scalar, 0, 0, 1);
        List<ParametricScalarImplementationChoice> parametricScalarImplementationChoices = getOnlyElement(scalar.getImplementations().getGenericImplementations()).getChoices();
        List<ImplementationDependency> dependencies = getOnlyElement(parametricScalarImplementationChoices).getDependencies();
        assertThat(dependencies).hasSize(1);

        FunctionMetadata functionMetadata = scalar.getFunctionMetadata();
        assertThat(functionMetadata.getSignature()).isEqualTo(expectedSignature);
        assertThat(functionMetadata.isDeterministic()).isTrue();
        assertThat(functionMetadata.isHidden()).isFalse();
        assertThat(functionMetadata.getDescription()).isEqualTo("Parametric scalar that uses TypeParameter with partially fixed type");
    }

    @Test
    public void testFunctionSetGroupsMultipleBlockPositionChoices()
            throws Throwable
    {
        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinitions(MultiChoiceFunctionSet.class);
        assertThat(functions).hasSize(1);
        FunctionMetadata metadata = getOnlyElement(functions).getFunctionMetadata();
        assertThat(metadata.getDescription()).isEqualTo("plain overload description");
        assertThat(metadata.isHidden()).isTrue();

        MultiChoiceFunctionSet.blockBlockHits.set(0);
        MultiChoiceFunctionSet.blockSliceHits.set(0);
        MultiChoiceFunctionSet.sliceBlockHits.set(0);
        MultiChoiceFunctionSet.sliceSliceHits.set(0);

        TestingFunctionResolution resolution = new TestingFunctionResolution(InternalFunctionBundle.builder().functions(MultiChoiceFunctionSet.class).build());
        FunctionManager manager = resolution.getPlannerContext().getFunctionManager();
        ResolvedFunction resolved = resolution.resolveFunction("multi_choice_eq", fromTypes(VARCHAR, VARCHAR));

        VariableWidthBlock left = (VariableWidthBlock) createStringsBlock("alpha", "beta");
        VariableWidthBlock right = (VariableWidthBlock) createStringsBlock("alpha", "gamma");

        MethodHandle blockBlock = manager.getScalarFunctionImplementation(resolved, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        assertThat((boolean) blockBlock.invokeExact((ValueBlock) left, 0, (ValueBlock) right, 0)).isTrue();
        assertThat(MultiChoiceFunctionSet.blockBlockHits.get()).isEqualTo(1);

        MethodHandle blockSlice = manager.getScalarFunctionImplementation(resolved, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL)).getMethodHandle();
        assertThat((boolean) blockSlice.invokeExact((ValueBlock) left, 0, utf8Slice("alpha"))).isTrue();
        assertThat(MultiChoiceFunctionSet.blockSliceHits.get()).isEqualTo(1);

        MethodHandle sliceBlock = manager.getScalarFunctionImplementation(resolved, simpleConvention(FAIL_ON_NULL, NEVER_NULL, VALUE_BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        assertThat((boolean) sliceBlock.invokeExact(utf8Slice("gamma"), (ValueBlock) right, 1)).isTrue();
        assertThat(MultiChoiceFunctionSet.sliceBlockHits.get()).isEqualTo(1);

        MethodHandle sliceSlice = manager.getScalarFunctionImplementation(resolved, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL)).getMethodHandle();
        assertThat((boolean) sliceSlice.invokeExact(utf8Slice("x"), utf8Slice("x"))).isTrue();
        assertThat(MultiChoiceFunctionSet.sliceSliceHits.get()).isEqualTo(1);
    }

    @Test
    public void testFunctionSetRejectsUnmatchedBlockPositionMethod()
    {
        assertTrinoExceptionThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(UnmatchedBlockPositionFunctionSet.class))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessageContaining("Block position method")
                .hasMessageContaining("only_block_position")
                .hasMessageContaining("does not match a scalar overload");
    }

    @Test
    public void testFunctionSetPairsBlockPositionByStaticMethodReceiver()
    {
        List<SqlScalarFunction> functions = ScalarFromAnnotationsParser.parseFunctionDefinitions(StaticMethodReceiverFunctionSet.class);
        assertThat(functions).hasSize(2);

        // Guard that FunctionSignatureKey includes the static-method receiver type
        ParametricScalar bigintScalar = (ParametricScalar) functions.stream()
                .filter(function -> function.getFunctionMetadata().getReceiverType().equals(Optional.of(type(StandardTypes.BIGINT))))
                .collect(onlyElement());
        ParametricScalar varcharScalar = (ParametricScalar) functions.stream()
                .filter(function -> function.getFunctionMetadata().getReceiverType().equals(Optional.of(type(StandardTypes.VARCHAR))))
                .collect(onlyElement());

        assertThat(getOnlyElement(bigintScalar.getImplementations().getExactImplementations().values()).getChoices())
                .extracting(ParametricScalarImplementationChoice::getArgumentConventions)
                .containsExactly(ImmutableList.of(NEVER_NULL));
        assertThat(getOnlyElement(varcharScalar.getImplementations().getExactImplementations().values()).getChoices())
                .extracting(ParametricScalarImplementationChoice::getArgumentConventions)
                .containsExactly(
                        ImmutableList.of(NEVER_NULL),
                        ImmutableList.of(VALUE_BLOCK_POSITION_NOT_NULL));
    }

    @Test
    public void testFunctionSetRejectsBlockPositionMissingNativeContainerType()
    {
        assertTrinoExceptionThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(MissingNativeContainerTypeFunctionSet.class))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessageContaining("Block position method")
                .hasMessageContaining("missing_native_container")
                .hasMessageContaining("does not match a scalar overload");
    }

    @Test
    public void testFunctionSetRejectsDuplicatePlainOverload()
    {
        assertTrinoExceptionThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(DuplicatePlainOverloadFunctionSet.class))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessageContaining("Duplicate scalar overload")
                .hasMessageContaining("dup_overload");
    }

    @Test
    public void testValueBlockChoicePreferredOverGenericBlockChoice()
    {
        ParametricScalar scalar = (ParametricScalar) getOnlyElement(ScalarFromAnnotationsParser.parseFunctionDefinition(ValueBlockAndGenericBlockScalar.class));
        assertThat(getOnlyElement(scalar.getImplementations().getExactImplementations().values()).getChoices())
                .extracting(ParametricScalarImplementationChoice::getArgumentConventions)
                .containsExactly(
                        ImmutableList.of(VALUE_BLOCK_POSITION_NOT_NULL),
                        ImmutableList.of(BLOCK_POSITION_NOT_NULL));
    }

    @Test
    public void testIncompatibleValueBlockChoiceSkippedInFavorOfPlainOverload()
            throws Throwable
    {
        TestingFunctionResolution resolution = new TestingFunctionResolution(InternalFunctionBundle.builder().functions(MismatchedValueBlockFunctionSet.class).build());
        FunctionManager manager = resolution.getPlannerContext().getFunctionManager();

        // Concrete BIGINT function with incompatible IntArrayBlock skips the block choice and adapts via plain
        ResolvedFunction badBigint = resolution.resolveFunction("bad_block_type", fromTypes(BIGINT));
        LongArrayBlockBuilder bigintBuilder = new LongArrayBlockBuilder(null, 1);
        bigintBuilder.writeLong(42L);
        ValueBlock bigintBlock = bigintBuilder.buildValueBlock();
        MethodHandle bigintHandle = manager.getScalarFunctionImplementation(badBigint, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        assertThat((long) bigintHandle.invokeExact(bigintBlock, 0)).isEqualTo(42L);

        // Generic Slice/VariableWidthBlock pair uses block choice for VARCHAR and falls back to plain for UUID (Int128ArrayBlock)
        ResolvedFunction genericVarchar = resolution.resolveFunction("generic_slice_len", fromTypes(VARCHAR));
        ValueBlock varcharBlock = createStringsBlock("hello");
        MethodHandle varcharHandle = manager.getScalarFunctionImplementation(genericVarchar, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        assertThat((long) varcharHandle.invokeExact(varcharBlock, 0)).isEqualTo(105L);

        ResolvedFunction genericUuid = resolution.resolveFunction("generic_slice_len", fromTypes(UuidType.UUID));
        BlockBuilder uuidBuilder = UuidType.UUID.createBlockBuilder(null, 1);
        UuidType.UUID.writeSlice(uuidBuilder, UuidType.javaUuidToTrinoUuid(UUID.fromString("123e4567-e89b-12d3-a456-426614174000")));
        ValueBlock uuidBlock = uuidBuilder.buildValueBlock();
        MethodHandle uuidHandle = manager.getScalarFunctionImplementation(genericUuid, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        assertThat((long) uuidHandle.invokeExact(uuidBlock, 0)).isEqualTo(16L);
    }

    public static final class MultiChoiceFunctionSet
    {
        private static final AtomicInteger sliceSliceHits = new AtomicInteger();
        private static final AtomicInteger blockSliceHits = new AtomicInteger();
        private static final AtomicInteger sliceBlockHits = new AtomicInteger();
        private static final AtomicInteger blockBlockHits = new AtomicInteger();

        private MultiChoiceFunctionSet() {}

        @ScalarFunction(value = "multi_choice_eq", hidden = true)
        @Description("plain overload description")
        @LiteralParameters({"x", "y"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean equal(@SqlType("varchar(x)") Slice left, @SqlType("varchar(y)") Slice right)
        {
            sliceSliceHits.incrementAndGet();
            return left.equals(right);
        }

        @ScalarFunction(value = "multi_choice_eq", hidden = false)
        @Description("block overload description")
        @LiteralParameters({"x", "y"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean equal(
                @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock leftBlock,
                @BlockIndex int leftPosition,
                @SqlType("varchar(y)") Slice right)
        {
            blockSliceHits.incrementAndGet();
            return leftBlock.getRawSlice().equals(leftBlock.getRawSliceOffset(leftPosition), leftBlock.getSliceLength(leftPosition), right, 0, right.length());
        }

        @ScalarFunction("multi_choice_eq")
        @LiteralParameters({"x", "y"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean equal(
                @SqlType("varchar(x)") Slice left,
                @BlockPosition @SqlType(value = "varchar(y)", nativeContainerType = Slice.class) VariableWidthBlock rightBlock,
                @BlockIndex int rightPosition)
        {
            sliceBlockHits.incrementAndGet();
            return left.equals(0, left.length(), rightBlock.getRawSlice(), rightBlock.getRawSliceOffset(rightPosition), rightBlock.getSliceLength(rightPosition));
        }

        @ScalarFunction("multi_choice_eq")
        @LiteralParameters({"x", "y"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean equal(
                @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock leftBlock,
                @BlockIndex int leftPosition,
                @BlockPosition @SqlType(value = "varchar(y)", nativeContainerType = Slice.class) VariableWidthBlock rightBlock,
                @BlockIndex int rightPosition)
        {
            blockBlockHits.incrementAndGet();
            return leftBlock.getRawSlice().equals(
                    leftBlock.getRawSliceOffset(leftPosition),
                    leftBlock.getSliceLength(leftPosition),
                    rightBlock.getRawSlice(),
                    rightBlock.getRawSliceOffset(rightPosition),
                    rightBlock.getSliceLength(rightPosition));
        }
    }

    public static final class UnmatchedBlockPositionFunctionSet
    {
        private UnmatchedBlockPositionFunctionSet() {}

        @ScalarFunction("only_block_position")
        @SqlType(StandardTypes.BIGINT)
        public static long onlyBlockPosition(
                @BlockPosition @SqlType(value = StandardTypes.VARCHAR, nativeContainerType = Slice.class) VariableWidthBlock block,
                @BlockIndex int position)
        {
            return block.getSliceLength(position);
        }
    }

    public static final class StaticMethodReceiverFunctionSet
    {
        private StaticMethodReceiverFunctionSet() {}

        @ScalarFunction("receiver_length")
        @StaticMethod(StandardTypes.BIGINT)
        @SqlType(StandardTypes.BIGINT)
        public static long bigintReceiver(@SqlType(StandardTypes.VARCHAR) Slice value)
        {
            return value.length();
        }

        @ScalarFunction("receiver_length")
        @StaticMethod(StandardTypes.VARCHAR)
        @SqlType(StandardTypes.BIGINT)
        public static long varcharReceiver(@SqlType(StandardTypes.VARCHAR) Slice value)
        {
            return value.length() + 1L;
        }

        @ScalarFunction("receiver_length")
        @StaticMethod(StandardTypes.VARCHAR)
        @SqlType(StandardTypes.BIGINT)
        public static long varcharReceiver(
                @BlockPosition @SqlType(value = StandardTypes.VARCHAR, nativeContainerType = Slice.class) VariableWidthBlock block,
                @BlockIndex int position)
        {
            return block.getSliceLength(position) + 1L;
        }
    }

    public static final class MissingNativeContainerTypeFunctionSet
    {
        private MissingNativeContainerTypeFunctionSet() {}

        @ScalarFunction("missing_native_container")
        @SqlType(StandardTypes.BIGINT)
        public static long measure(@SqlType(StandardTypes.VARCHAR) Slice value)
        {
            return value.length();
        }

        @ScalarFunction("missing_native_container")
        @SqlType(StandardTypes.BIGINT)
        public static long measure(
                @BlockPosition @SqlType(StandardTypes.VARCHAR) VariableWidthBlock block,
                @BlockIndex int position)
        {
            return block.getSliceLength(position);
        }
    }

    public static final class DuplicatePlainOverloadFunctionSet
    {
        private DuplicatePlainOverloadFunctionSet() {}

        @ScalarFunction("dup_overload")
        @SqlType(StandardTypes.BIGINT)
        public static long first(@Name("a") @SqlType(StandardTypes.VARCHAR) Slice value)
        {
            return value.length();
        }

        @ScalarFunction("dup_overload")
        @SqlType(StandardTypes.BIGINT)
        public static long second(@Name("b") @SqlType(StandardTypes.VARCHAR) Slice value)
        {
            return value.length();
        }

        @ScalarFunction("dup_overload")
        @SqlType(StandardTypes.BIGINT)
        public static long blockOverload(
                @BlockPosition @SqlType(value = StandardTypes.VARCHAR, nativeContainerType = Slice.class) VariableWidthBlock block,
                @BlockIndex int position)
        {
            return block.getSliceLength(position);
        }
    }

    @ScalarFunction("value_block_beats_generic_block")
    public static final class ValueBlockAndGenericBlockScalar
    {
        private ValueBlockAndGenericBlockScalar() {}

        // Method name sorts before zValueBlock so tie-breaking must come from choice ordering.
        @SqlType(StandardTypes.BIGINT)
        public static long aGenericBlock(
                @BlockPosition @SqlType(value = StandardTypes.VARCHAR, nativeContainerType = Slice.class) Block block,
                @BlockIndex int position)
        {
            return VARCHAR.getSlice(block, position).length();
        }

        @SqlType(StandardTypes.BIGINT)
        public static long zValueBlock(
                @BlockPosition @SqlType(value = StandardTypes.VARCHAR, nativeContainerType = Slice.class) VariableWidthBlock block,
                @BlockIndex int position)
        {
            return block.getSliceLength(position);
        }
    }

    public static final class MismatchedValueBlockFunctionSet
    {
        private MismatchedValueBlockFunctionSet() {}

        @ScalarFunction("bad_block_type")
        @SqlType(StandardTypes.BIGINT)
        public static long badBlockType(@SqlType(StandardTypes.BIGINT) long value)
        {
            return value;
        }

        @ScalarFunction("bad_block_type")
        @SqlType(StandardTypes.BIGINT)
        public static long badBlockType(
                @BlockPosition @SqlType(value = StandardTypes.BIGINT, nativeContainerType = long.class) IntArrayBlock block,
                @BlockIndex int position)
        {
            return block.getInt(position);
        }

        @ScalarFunction("generic_slice_len")
        @TypeParameter("T")
        @SqlType(StandardTypes.BIGINT)
        public static long genericSliceLength(@SqlType("T") Slice value)
        {
            return value.length();
        }

        @ScalarFunction("generic_slice_len")
        @TypeParameter("T")
        @TypeParameterSpecialization(name = "T", nativeContainerType = Slice.class)
        @SqlType(StandardTypes.BIGINT)
        public static long genericSliceLength(
                @BlockPosition @SqlType(value = "T", nativeContainerType = Slice.class) VariableWidthBlock block,
                @BlockIndex int position)
        {
            // Distinct sentinel (+100) to confirm VariableWidthBlock types hit the block choice
            return block.getSliceLength(position) + 100L;
        }
    }
}
