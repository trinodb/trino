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
package io.trino.metadata;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.FeaturesConfig;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.NodeVersion;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionBundle;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeVariableConstraint;
import io.trino.spi.function.VariableDeclaration;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.NumericExpression;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TemplateParameter;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.TypeTemplate;
import io.trino.spi.type.TypeTemplates;
import io.trino.type.BlockTypeOperators;
import io.trino.type.UnknownType;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandles;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.metadata.InternalFunctionBundle.extractFunctions;
import static io.trino.metadata.OperatorNameUtil.mangleOperatorName;
import static io.trino.metadata.OperatorNameUtil.unmangleOperator;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.function.TypeVariableConstraint.typeVariable;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypeDescriptors;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.parseTypeTemplate;
import static io.trino.testing.InterfaceTestUtils.assertAllMethodsOverridden;
import static java.util.Collections.nCopies;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestGlobalFunctionCatalog
{
    @Test
    void testEverythingImplemented()
            throws Exception
    {
        assertAllMethodsOverridden(FunctionProvider.class, GlobalFunctionCatalog.class, Set.of(
                // Default implementation of getTableFunctionProcessorProviderFactory is OK
                FunctionProvider.class.getMethod("getTableFunctionProcessorProviderFactory", ConnectorTableFunctionHandle.class)));
    }

    @Test
    public void testIdentityCast()
    {
        BoundSignature exactOperator = new TestingFunctionResolution().getCoercion(HYPER_LOG_LOG, HYPER_LOG_LOG).signature();
        assertThat(exactOperator).isEqualTo(new BoundSignature(builtinFunctionName(CAST), HYPER_LOG_LOG, ImmutableList.of(HYPER_LOG_LOG)));
    }

    @Test
    public void testExactMatchBeforeCoercion()
    {
        TestingFunctionResolution functionResolution = new TestingFunctionResolution();
        boolean foundOperator = false;
        for (FunctionMetadata function : listOperators(functionResolution)) {
            OperatorType operatorType = unmangleOperator(function.getCanonicalName());
            if (operatorType == CAST || operatorType == OperatorType.SATURATED_FLOOR_CAST) {
                continue;
            }
            if (function.getSignature().isGeneric()) {
                continue;
            }
            if (function.getSignature().getArgumentTypes().stream().anyMatch(TypeTemplates::isCalculated)) {
                continue;
            }
            List<Type> argumentTypes = function.getSignature().getArgumentTypes().stream()
                    .map(TypeTemplates::toTypeDescriptor)
                    .map(functionResolution.getPlannerContext().getTypeManager()::getType)
                    .collect(toImmutableList());
            BoundSignature exactOperator = functionResolution.resolveOperator(operatorType, argumentTypes).signature();
            assertThat(exactOperator.toSignature()).isEqualTo(function.getSignature());
            foundOperator = true;
        }
        assertThat(foundOperator).isTrue();
    }

    @Test
    public void testSignatureRenderingMatchesGroundForm()
    {
        TypeOperators typeOperators = new TypeOperators();
        FunctionBundle functions = SystemFunctionBundle.create(new FeaturesConfig(), typeOperators, new BlockTypeOperators(typeOperators), NodeVersion.UNKNOWN);
        for (FunctionMetadata function : functions.getFunctions()) {
            Signature signature = function.getSignature();

            // FunctionId derives from the rendered signature, so re-deriving it must reproduce the registered id
            assertThat(FunctionId.toFunctionId(function.getCanonicalName(), signature, function.getReceiverType()))
                    .isEqualTo(function.getFunctionId());

            // A ground template must render exactly as the ground signature it lowers to: FunctionId and
            // error messages use the template rendering, while resolved types print the ground form
            Stream.concat(signature.getArgumentTypes().stream(), Stream.of(signature.getReturnType()))
                    .filter(TestGlobalFunctionCatalog::isGround)
                    .forEach(template -> assertThat(template.render())
                            .isEqualTo(TypeTemplates.toTypeDescriptor(template).toString()));
        }
    }

    private static boolean isGround(TypeTemplate template)
    {
        return switch (template) {
            case TypeTemplate.TypeVariable _ -> false;
            case TypeTemplate.TypeApplication(_, List<TemplateParameter> parameters) -> parameters.stream().allMatch(parameter -> switch (parameter) {
                case TemplateParameter.TypeArgument(_, TypeTemplate type) -> isGround(type);
                case TemplateParameter.NumericArgument(NumericExpression value) -> value instanceof NumericExpression.Literal;
                case TemplateParameter.TextArgument _ -> true;
                case TemplateParameter.TextVariable _ -> false;
            });
        };
    }

    // A plain varchar parameter takes a string of the default collation that the function does not
    // compare, and a function that compares its strings by code point declares a collation variable
    // compared in ucs_basic. Every other built-in declares a collation variable it combines or
    // determines, so a new built-in is classified deliberately.
    @Test
    public void testFunctionsOverDefaultCollationStrings()
    {
        TypeOperators typeOperators = new TypeOperators();
        FunctionBundle functions = SystemFunctionBundle.create(new FeaturesConfig(), typeOperators, new BlockTypeOperators(typeOperators), NodeVersion.UNKNOWN);
        Set<String> plain = functions.getFunctions().stream()
                .filter(function -> !isCast(function))
                .filter(function -> function.getSignature().getArgumentTypes().stream().anyMatch(TestGlobalFunctionCatalog::hasPlainVarchar))
                .map(FunctionMetadata::getCanonicalName)
                .collect(toImmutableSet());
        assertThat(plain).containsExactlyInAnyOrder(
                "$internal$dynamic_filter_function",
                "$internal$dynamic_filter_nullable_function",
                "$like",
                "$like_pattern",
                "$operator$SUBSCRIPT",
                "json_array_contains",
                "normalize",
                "regexp_replace",
                "replace",
                "translate");
        Set<String> comparedInCodePoints = functions.getFunctions().stream()
                .filter(function -> function.getSignature().getVariables().stream()
                        .anyMatch(variable -> variable instanceof VariableDeclaration.CollationVariable(_, _, Optional<String> comparedIn) && comparedIn.equals(Optional.of("ucs_basic"))))
                .map(FunctionMetadata::getCanonicalName)
                .collect(toImmutableSet());
        assertThat(comparedInCodePoints).containsExactlyInAnyOrder(
                "approx_most_frequent",
                "approx_set",
                "cosine_distance",
                "cosine_similarity",
                "ends_with",
                "hamming_distance",
                "json_array_contains",
                "levenshtein_distance",
                "ltrim",
                "regexp_count",
                "regexp_extract",
                "regexp_extract_all",
                "regexp_like",
                "regexp_position",
                "regexp_replace",
                "regexp_split",
                "replace",
                "rtrim",
                "split",
                "split_part",
                "split_to_map",
                "split_to_multimap",
                "starts_with",
                "strpos",
                "translate",
                "trim",
                "url_extract_parameter");
    }

    private static boolean isCast(FunctionMetadata function)
    {
        String name = function.getCanonicalName();
        return name.equals(mangleOperatorName(OperatorType.CAST)) || name.equals(mangleOperatorName(OperatorType.SATURATED_FLOOR_CAST));
    }

    private static boolean hasPlainVarchar(TypeTemplate template)
    {
        return switch (template) {
            case TypeTemplate.TypeVariable _ -> false;
            case TypeTemplate.TypeApplication(String base, List<TemplateParameter> parameters) -> {
                if (base.equalsIgnoreCase(StandardTypes.VARCHAR)) {
                    yield parameters.stream().noneMatch(parameter -> parameter instanceof TemplateParameter.TextVariable || parameter instanceof TemplateParameter.TextArgument);
                }
                yield parameters.stream().anyMatch(parameter -> parameter instanceof TemplateParameter.TypeArgument(_, TypeTemplate type) && hasPlainVarchar(type));
            }
        };
    }

    @Test
    public void testDuplicateFunctions()
    {
        FunctionBundle functionBundle = extractFunctions(CustomAdd.class);

        TypeOperators typeOperators = new TypeOperators();
        GlobalFunctionCatalog globalFunctionCatalog = new GlobalFunctionCatalog(
                () -> { throw new UnsupportedOperationException(); },
                () -> { throw new UnsupportedOperationException(); },
                () -> { throw new UnsupportedOperationException(); });
        globalFunctionCatalog.addFunctions(SystemFunctionBundle.create(new FeaturesConfig(), typeOperators, new BlockTypeOperators(typeOperators), NodeVersion.UNKNOWN));
        globalFunctionCatalog.addFunctions(functionBundle);
        assertThatThrownBy(() -> globalFunctionCatalog.addFunctions(functionBundle))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("\\QFunction already registered: custom_add(bigint,bigint):bigint\\E");
    }

    @Test
    public void testConflictingScalarAggregation()
    {
        FunctionBundle functions = extractFunctions(ScalarSum.class);

        TypeOperators typeOperators = new TypeOperators();
        GlobalFunctionCatalog globalFunctionCatalog = new GlobalFunctionCatalog(
                () -> { throw new UnsupportedOperationException(); },
                () -> { throw new UnsupportedOperationException(); },
                () -> { throw new UnsupportedOperationException(); });
        globalFunctionCatalog.addFunctions(SystemFunctionBundle.create(new FeaturesConfig(), typeOperators, new BlockTypeOperators(typeOperators), NodeVersion.UNKNOWN));
        assertThatThrownBy(() -> globalFunctionCatalog.addFunctions(functions))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("'sum' is both an aggregation and a scalar function");
    }

    @Test
    public void testResolveFunctionByExactMatch()
    {
        assertThatResolveFunction()
                .among(functionSignature("bigint", "bigint"))
                .forParameters(BIGINT, BIGINT)
                .returns(functionSignature("bigint", "bigint"));
    }

    @Test
    public void testResolveTypeParametrizedFunction()
    {
        assertThatResolveFunction()
                .among(functionSignature(ImmutableList.of("T", "T"), "boolean", ImmutableList.of(typeVariable("T"))))
                .forParameters(BIGINT, BIGINT)
                .returns(functionSignature("bigint", "bigint"));
    }

    @Test
    public void testResolveFunctionPrefersDeclaredTypeOverTypeVariable()
    {
        // each generic declaration binds the argument exactly, and each binds the other's declared
        // argument, so the one declaring a type where the other declares a variable is chosen,
        // whatever the order of the candidates
        assertThatResolveFunction()
                .among(
                        functionSignature(ImmutableList.of("T"), "bigint", ImmutableList.of(typeVariable("T"))),
                        functionSignature(ImmutableList.of("array(E)"), "boolean", ImmutableList.of(typeVariable("E"))))
                .forParameters(new ArrayType(BIGINT))
                .returns(functionSignature(ImmutableList.of("array(bigint)"), "boolean"));
        assertThatResolveFunction()
                .among(
                        functionSignature(ImmutableList.of("array(E)"), "boolean", ImmutableList.of(typeVariable("E"))),
                        functionSignature(ImmutableList.of("T"), "bigint", ImmutableList.of(typeVariable("T"))))
                .forParameters(new ArrayType(BIGINT))
                .returns(functionSignature(ImmutableList.of("array(bigint)"), "boolean"));
        // other arguments still choose the declaration over the variable
        assertThatResolveFunction()
                .among(
                        functionSignature(ImmutableList.of("T"), "bigint", ImmutableList.of(typeVariable("T"))),
                        functionSignature(ImmutableList.of("array(E)"), "boolean", ImmutableList.of(typeVariable("E"))))
                .forParameters(BIGINT)
                .returns(functionSignature(ImmutableList.of("bigint"), "bigint"));
    }

    @Test
    public void testResolveFunctionAmbiguousWithRecurringTypeVariable()
    {
        // f(bigint, U) names a type where f(T, T) declares T, but T also requires the arguments to
        // agree, so neither is more specific, in either order of the candidates
        for (boolean reversed : new boolean[] {false, true}) {
            Signature.Builder same = functionSignature(ImmutableList.of("T", "T"), "bigint", ImmutableList.of(typeVariable("T")));
            Signature.Builder first = functionSignature(ImmutableList.of("bigint", "U"), "boolean", ImmutableList.of(typeVariable("U")));
            assertThatThrownBy(() -> assertThatResolveFunction()
                    .among(reversed ? new Signature.Builder[] {first, same} : new Signature.Builder[] {same, first})
                    .forParameters(BIGINT, BIGINT)
                    .returns(functionSignature(ImmutableList.of("bigint", "bigint"), "bigint")))
                    .hasMessageContaining("Could not choose a best candidate operator");
        }
    }

    @Test
    public void testResolveFunctionAmbiguousWithConstrainedVariable()
    {
        // f(U, V) requires V to be orderable, which f(bigint, T) does not, while f(bigint, T) names a
        // type where f(U, V) declares U: neither is more specific, in either order of the candidates
        for (boolean reversed : new boolean[] {false, true}) {
            Signature.Builder named = functionSignature(ImmutableList.of("bigint", "T"), "bigint", ImmutableList.of(typeVariable("T")));
            Signature.Builder orderable = functionSignature(
                    ImmutableList.of("U", "V"),
                    "boolean",
                    ImmutableList.of(typeVariable("U"), TypeVariableConstraint.builder("V").orderableRequired().build()));
            assertThatThrownBy(() -> assertThatResolveFunction()
                    .among(reversed ? new Signature.Builder[] {orderable, named} : new Signature.Builder[] {named, orderable})
                    .forParameters(BIGINT, BIGINT)
                    .returns(functionSignature(ImmutableList.of("bigint", "bigint"), "bigint")))
                    .hasMessageContaining("Could not choose a best candidate operator");
        }
    }

    @Test
    public void testResolveFunctionAmbiguousWithAgreementElsewhere()
    {
        // f(bigint, U, W) names a type where f(T, V, V) declares T, but f(T, V, V) requires its last
        // two arguments to agree, which f(bigint, U, W) does not, so neither is more specific
        for (boolean reversed : new boolean[] {false, true}) {
            Signature.Builder agreeing = functionSignature(ImmutableList.of("T", "V", "V"), "bigint", ImmutableList.of(typeVariable("T"), typeVariable("V")));
            Signature.Builder first = functionSignature(ImmutableList.of("bigint", "U", "W"), "boolean", ImmutableList.of(typeVariable("U"), typeVariable("W")));
            assertThatThrownBy(() -> assertThatResolveFunction()
                    .among(reversed ? new Signature.Builder[] {first, agreeing} : new Signature.Builder[] {agreeing, first})
                    .forParameters(BIGINT, BIGINT, BIGINT)
                    .returns(functionSignature(ImmutableList.of("bigint", "bigint", "bigint"), "bigint")))
                    .hasMessageContaining("Could not choose a best candidate operator");
        }
    }

    @Test
    public void testResolveFunctionKeepsChoiceAmongIncomparableCoercedCandidates()
    {
        // f(bigint, bigint) and f(T, T) each bind the other once the integer is coerced, and their
        // declarations are incomparable by the structural rule, so the comparison does not make
        // the call ambiguous: the candidates are chosen among as without it
        for (boolean reversed : new boolean[] {false, true}) {
            Signature.Builder declared = functionSignature(ImmutableList.of("bigint", "bigint"), "boolean");
            Signature.Builder same = functionSignature(ImmutableList.of("T", "T"), "boolean", ImmutableList.of(typeVariable("T")));
            assertThatResolveFunction()
                    .among(reversed ? new Signature.Builder[] {same, declared} : new Signature.Builder[] {declared, same})
                    .forParameters(INTEGER, BIGINT)
                    .returns(functionSignature(ImmutableList.of("bigint", "bigint"), "boolean"));
        }
    }

    @Test
    public void testResolveFunctionAmbiguousWithoutStrictlyMoreSpecific()
    {
        // each declaration binds the other's arguments and neither declares a type where the other
        // declares a variable, so the call is ambiguous in either order of the candidates
        for (boolean reversed : new boolean[] {false, true}) {
            Signature.Builder pair = functionSignature(ImmutableList.of("T", "U"), "bigint", ImmutableList.of(typeVariable("T"), typeVariable("U")));
            Signature.Builder same = functionSignature(ImmutableList.of("T", "T"), "boolean", ImmutableList.of(typeVariable("T")));
            assertThatThrownBy(() -> assertThatResolveFunction()
                    .among(reversed ? new Signature.Builder[] {same, pair} : new Signature.Builder[] {pair, same})
                    .forParameters(BIGINT, BIGINT)
                    .returns(functionSignature(ImmutableList.of("bigint", "bigint"), "bigint")))
                    .hasMessageContaining("Could not choose a best candidate operator");
        }
    }

    @Test
    public void testResolveFunctionWithCoercion()
    {
        assertThatResolveFunction()
                .among(
                        functionSignature("decimal(p,s)", "double"),
                        functionSignature("decimal(p,s)", "decimal(p,s)"),
                        functionSignature("double", "double"))
                .forParameters(BIGINT, BIGINT)
                .returns(functionSignature("decimal(19,0)", "decimal(19,0)"));
    }

    @Test
    public void testAmbiguousCallWithNoCoercion()
    {
        assertThatResolveFunction()
                .among(
                        functionSignature("decimal(p,s)", "decimal(p,s)"),
                        functionSignature(ImmutableList.of("T", "T"), "boolean", ImmutableList.of(typeVariable("T"))))
                .forParameters(createDecimalType(3, 1), createDecimalType(3, 1))
                .returns(functionSignature("decimal(3,1)", "decimal(3,1)"));
    }

    @Test
    public void testAmbiguousCallWithCoercion()
    {
        assertThatResolveFunction()
                .among(
                        functionSignature("decimal(p,s)", "double"),
                        functionSignature("double", "decimal(p,s)"))
                .forParameters(BIGINT, BIGINT)
                .failsWithMessage(
                        """
                        Could not choose a best candidate operator. Explicit type casts must be added.
                        Actual types: (bigint, bigint)
                        Candidates are:
                        \t * (decimal(19,0),double):boolean
                        \t * (double,decimal(19,0)):boolean
                        """);

        assertThatResolveFunction()
                .among(
                        functionSignature("decimal(p,s)", "double", "varchar"),
                        functionSignature("double", "decimal(p,s)", "varchar"))
                .forParameters(BIGINT, BIGINT, VARCHAR)
                .failsWithMessage(
                        """
                        Could not choose a best candidate operator. Explicit type casts must be added.
                        Actual types: (bigint, bigint, varchar)
                        Candidates are:
                        \t * (decimal(19,0),double,varchar):boolean
                        \t * (double,decimal(19,0),varchar):boolean
                        """);
    }

    @Test
    public void testResolveFunctionWithCoercionInTypes()
    {
        assertThatResolveFunction()
                .among(
                        functionSignature("array(decimal(p,s))", "array(double)"),
                        functionSignature("array(decimal(p,s))", "array(decimal(p,s))"),
                        functionSignature("array(double)", "array(double)"))
                .forParameters(new ArrayType(BIGINT), new ArrayType(BIGINT))
                .returns(functionSignature("array(decimal(19,0))", "array(decimal(19,0))"));
    }

    @Test
    public void testResolveFunctionWithVariableArity()
    {
        assertThatResolveFunction()
                .among(
                        functionSignature("double", "double", "double"),
                        functionSignature("decimal(p,s)").variableArity())
                .forParameters(BIGINT, BIGINT, BIGINT)
                .returns(functionSignature("decimal(19,0)", "decimal(19,0)", "decimal(19,0)"));

        assertThatResolveFunction()
                .among(
                        functionSignature("double", "double", "double"),
                        functionSignature("bigint").variableArity())
                .forParameters(BIGINT, BIGINT, BIGINT)
                .returns(functionSignature("bigint", "bigint", "bigint"));
    }

    @Test
    public void testResolveFunctionWithVariadicBound()
    {
        assertThatResolveFunction()
                .among(
                        functionSignature("bigint", "bigint", "bigint"),
                        functionSignature(
                                ImmutableList.of("T1", "T2", "T3"),
                                "boolean",
                                ImmutableList.of(
                                        TypeVariableConstraint.builder("T1").rowType().build(),
                                        TypeVariableConstraint.builder("T2").rowType().build(),
                                        TypeVariableConstraint.builder("T3").rowType().build())))
                .forParameters(UnknownType.UNKNOWN, BIGINT, BIGINT)
                .returns(functionSignature("bigint", "bigint", "bigint"));
    }

    @Test
    public void testResolveFunctionForUnknown()
    {
        assertThatResolveFunction()
                .among(functionSignature("bigint"))
                .forParameters(UnknownType.UNKNOWN)
                .returns(functionSignature("bigint"));

        // when coercion between the types exist, and the most specific function can be determined with the main algorithm
        assertThatResolveFunction()
                .among(
                        functionSignature("bigint"),
                        functionSignature("integer"))
                .forParameters(UnknownType.UNKNOWN)
                .returns(functionSignature("integer"));

        // function that requires only unknown coercion must be preferred
        assertThatResolveFunction()
                .among(
                        functionSignature("bigint", "bigint"),
                        functionSignature("integer", "integer"))
                .forParameters(UnknownType.UNKNOWN, BIGINT)
                .returns(functionSignature("bigint", "bigint"));

        // when coercion between the types doesn't exist, but the return type is the same, so the random function must be chosen
        assertThatResolveFunction()
                .among(
                        functionSignature(ImmutableList.of("JoniRegExp"), "boolean"),
                        functionSignature(ImmutableList.of("integer"), "boolean"))
                .forParameters(UnknownType.UNKNOWN)
                // any function can be selected, but to make it deterministic we sort function signatures alphabetically
                .returns(functionSignature("JoniRegExp"));

        // when the return type is different
        assertThatResolveFunction()
                .among(
                        functionSignature(ImmutableList.of("JoniRegExp"), "JoniRegExp"),
                        functionSignature(ImmutableList.of("integer"), "integer"))
                .forParameters(UnknownType.UNKNOWN)
                .failsWithMessage(
                        """
                        Could not choose a best candidate operator. Explicit type casts must be added.
                        Actual types: (unknown)
                        Candidates are:
                        \t * (joniregexp):joniregexp
                        \t * (integer):integer
                        """);
    }

    private static List<FunctionMetadata> listOperators(TestingFunctionResolution functionResolution)
    {
        Set<String> operatorNames = Arrays.stream(OperatorType.values())
                .map(OperatorNameUtil::mangleOperatorName)
                .collect(toImmutableSet());

        return functionResolution.listGlobalFunctions().stream()
                .filter(function -> operatorNames.contains(function.getCanonicalName()))
                .collect(toImmutableList());
    }

    private static Signature.Builder functionSignature(String... argumentTypes)
    {
        return functionSignature(ImmutableList.copyOf(argumentTypes), "boolean");
    }

    private static Signature.Builder functionSignature(List<String> arguments, String returnType)
    {
        return functionSignature(arguments, returnType, ImmutableList.of());
    }

    private static Signature.Builder functionSignature(List<String> arguments, String returnType, List<TypeVariableConstraint> typeVariableConstraints)
    {
        Set<String> literalParameters = ImmutableSet.of("p", "s", "p1", "s1", "p2", "s2", "p3", "s3");
        Set<String> typeVariables = typeVariableConstraints.stream()
                .map(TypeVariableConstraint::getName)
                .collect(toImmutableSet());
        Signature.Builder builder = Signature.builder()
                .returnType(parseTypeTemplate(returnType, typeVariables, literalParameters))
                .typeVariableConstraints(typeVariableConstraints);
        arguments.forEach(argument -> builder.argumentType(parseTypeTemplate(argument, typeVariables, literalParameters)));
        return builder;
    }

    private static ResolveFunctionAssertion assertThatResolveFunction()
    {
        return new ResolveFunctionAssertion();
    }

    private static class ResolveFunctionAssertion
    {
        private static final String TEST_FUNCTION_NAME = "TEST_FUNCTION_NAME";

        private List<Signature.Builder> functionSignatures = ImmutableList.of();
        private List<TypeDescriptor> parameterTypes = ImmutableList.of();

        public ResolveFunctionAssertion among(Signature.Builder... functionSignatures)
        {
            this.functionSignatures = ImmutableList.copyOf(functionSignatures);
            return this;
        }

        public ResolveFunctionAssertion forParameters(Type... parameters)
        {
            this.parameterTypes = parseTypeDescriptors(parameters);
            return this;
        }

        public ResolveFunctionAssertion returns(Signature.Builder functionSignature)
        {
            Signature expectedSignature = functionSignature.build();
            Signature actualSignature = resolveSignature().toSignature();
            assertThat(actualSignature).isEqualTo(expectedSignature);
            return this;
        }

        public ResolveFunctionAssertion failsWithMessage(String message)
        {
            assertThatThrownBy(this::resolveSignature)
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage(message);
            return this;
        }

        private BoundSignature resolveSignature()
        {
            return new TestingFunctionResolution(createFunctionsFromSignatures())
                    .resolveFunction(TEST_FUNCTION_NAME, fromTypeDescriptors(parameterTypes))
                    .signature();
        }

        private InternalFunctionBundle createFunctionsFromSignatures()
        {
            ImmutableList.Builder<SqlFunction> functions = ImmutableList.builder();
            for (Signature.Builder functionSignature : functionSignatures) {
                FunctionMetadata functionMetadata = FunctionMetadata.scalarBuilder(TEST_FUNCTION_NAME)
                        .signature(functionSignature.build())
                        .nondeterministic()
                        .description("testing function that does nothing")
                        .build();
                functions.add(new SqlScalarFunction(functionMetadata)
                {
                    @Override
                    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
                    {
                        return new ChoicesSpecializedSqlScalarFunction(
                                boundSignature,
                                FAIL_ON_NULL,
                                nCopies(boundSignature.getArity(), NEVER_NULL),
                                MethodHandles.identity(Void.class));
                    }
                });
            }
            return new InternalFunctionBundle(functions.build());
        }

        private static List<TypeDescriptor> parseTypeDescriptors(Type... signatures)
        {
            return ImmutableList.copyOf(signatures)
                    .stream()
                    .map(Type::getTypeDescriptor)
                    .collect(toList());
        }
    }

    public static final class ScalarSum
    {
        private ScalarSum() {}

        @ScalarFunction
        @SqlType(StandardTypes.BIGINT)
        public static long sum(@SqlType(StandardTypes.BIGINT) long a, @SqlType(StandardTypes.BIGINT) long b)
        {
            return a + b;
        }
    }

    public static final class CustomAdd
    {
        private CustomAdd() {}

        @ScalarFunction
        @SqlType(StandardTypes.BIGINT)
        public static long customAdd(@SqlType(StandardTypes.BIGINT) long x, @SqlType(StandardTypes.BIGINT) long y)
        {
            return x + y;
        }
    }
}
