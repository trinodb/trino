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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BufferedArrayValueBuilder;
import io.trino.spi.expression.Constant;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.PartialEvaluationContext;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.function.Signature;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.sql.gen.lambda.UnaryFunctionInterface;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.PartialEvaluationContext.remainingSignature;
import static io.trino.spi.type.Chars.padSpaces;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.parseTypeTemplate;
import static io.trino.type.TypeCalculation.parseNumericExpression;
import static io.trino.util.Reflection.constructorMethodHandle;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.invoke.MethodHandles.filterArguments;
import static java.lang.invoke.MethodHandles.insertArguments;
import static java.lang.invoke.MethodHandles.permuteArguments;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Objects.requireNonNull;

/**
 * The regexp_* functions, shared by all regex libraries.
 * <p>
 * The pattern is the second argument (0-based index 1). When it is a constant, partial evaluation
 * validates the pattern at planning time and compiles it once (shared across evaluators or once
 * per evaluator instance, depending on the library). Otherwise the pattern is compiled for every
 * row. Every function is registered for unbounded {@code varchar} patterns and for {@code char(p)}
 * patterns, which keep their trailing spaces.
 */
public final class RegexpFunctions
{
    private static final int PATTERN_POSITION = 1;
    private static final Set<Integer> PATTERN_POSITIONS = ImmutableSet.of(PATTERN_POSITION);
    private static final ArrayType VARCHAR_ARRAY = new ArrayType(VARCHAR);

    // Longest possible output is when the pattern is empty, then the replacement will be placed in between
    // any two letters of source (x + 1) times. As the replacement may be wildcard and the wildcard input that takes two letters
    // can produce (x) length output its max length is (x * y / 2); however for (x < 2), (y) itself (without wildcards)
    // may be longer, so we choose max of (x * y / 2) and (y). We then add the length we've added to basic length of source (x)
    // to get the formula: x + max(x * y / 2, y) * (x + 1)
    private static final String REPLACE_LENGTH = "min(2147483647, x + max(x * y / 2, y) * (x + 1))";

    private static final MethodHandle COMPILE = methodHandle(RegexpFunctions.class, "compile", Function.class, int.class, Slice.class);
    private static final MethodHandle COMPILE_PREPARED = methodHandle(RegexpFunctions.class, "compilePrepared", Function.class, Slice.class);
    private static final MethodHandle NEW_REPLACE_LAMBDA = constructorMethodHandle(ReplaceLambda.class, Regexp.class);
    private static final MethodHandle NEW_PER_INSTANCE_REPLACE_LAMBDA = methodHandle(RegexpFunctions.class, "newPerInstanceReplaceLambda", Function.class, Slice.class);
    private static final MethodHandle NEW_DYNAMIC_REPLACE_LAMBDA = constructorMethodHandle(DynamicReplaceLambda.class, Function.class, int.class);

    private static final MethodHandle LIKE = methodHandle(Regexp.class, "like", Slice.class);
    private static final MethodHandle REPLACE = methodHandle(Regexp.class, "replace", Slice.class, Slice.class);
    private static final MethodHandle REPLACE_LAMBDA = methodHandle(ReplaceLambda.class, "replace", Slice.class, UnaryFunctionInterface.class);
    private static final MethodHandle DYNAMIC_REPLACE_LAMBDA = methodHandle(DynamicReplaceLambda.class, "replace", Slice.class, Slice.class, UnaryFunctionInterface.class);
    private static final MethodHandle EXTRACT_ALL = methodHandle(Regexp.class, "extractAll", Slice.class, long.class);
    private static final MethodHandle EXTRACT = methodHandle(Regexp.class, "extract", Slice.class, long.class);
    private static final MethodHandle SPLIT = methodHandle(Regexp.class, "split", Slice.class);
    private static final MethodHandle POSITION = methodHandle(Regexp.class, "position", Slice.class, long.class, long.class);
    private static final MethodHandle COUNT = methodHandle(Regexp.class, "count", Slice.class);

    private static final List<Definition> DEFINITIONS = ImmutableList.of(
            new Definition(
                    "regexp_like",
                    "Returns whether the pattern is contained within the string",
                    "boolean",
                    "varchar(x)",
                    List.of(),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    LIKE),
            new Definition(
                    "regexp_replace",
                    "Removes substrings matching a regular expression",
                    "varchar(x)",
                    "varchar(x)",
                    List.of(),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    insertArguments(REPLACE, 2, Slices.EMPTY_SLICE)),
            new Definition(
                    "regexp_replace",
                    "Replaces substrings matching a regular expression by given string",
                    "varchar(z)",
                    "varchar(x)",
                    List.of(Argument.value("varchar(y)")),
                    Set.of("x", "y"),
                    Map.of("z", REPLACE_LENGTH),
                    FAIL_ON_NULL,
                    REPLACE),
            new Definition(
                    "regexp_replace",
                    "Replaces substrings matching a regular expression using a lambda function",
                    "varchar",
                    "varchar",
                    List.of(Argument.lambda("function(array(varchar), varchar(x))")),
                    Set.of("x"),
                    Map.of(),
                    NULLABLE_RETURN,
                    REPLACE_LAMBDA),
            new Definition(
                    "regexp_extract_all",
                    "String(s) extracted using the given pattern",
                    "array(varchar(x))",
                    "varchar(x)",
                    List.of(),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    insertArguments(EXTRACT_ALL, 2, 0L)),
            new Definition(
                    "regexp_extract_all",
                    "Group(s) extracted using the given pattern",
                    "array(varchar(x))",
                    "varchar(x)",
                    List.of(Argument.value("bigint")),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    EXTRACT_ALL),
            new Definition(
                    "regexp_extract",
                    "String extracted using the given pattern",
                    "varchar(x)",
                    "varchar(x)",
                    List.of(),
                    Set.of("x"),
                    Map.of(),
                    NULLABLE_RETURN,
                    insertArguments(EXTRACT, 2, 0L)),
            new Definition(
                    "regexp_extract",
                    "Returns regex group of extracted string with a pattern",
                    "varchar(x)",
                    "varchar(x)",
                    List.of(Argument.value("bigint")),
                    Set.of("x"),
                    Map.of(),
                    NULLABLE_RETURN,
                    EXTRACT),
            new Definition(
                    "regexp_split",
                    "Returns array of strings split by pattern",
                    "array(varchar(x))",
                    "varchar(x)",
                    List.of(),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    SPLIT),
            new Definition(
                    "regexp_position",
                    "Returns the index of the matched substring",
                    "integer",
                    "varchar(x)",
                    List.of(),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    insertArguments(POSITION, 2, 1L, 1L)),
            new Definition(
                    "regexp_position",
                    "Returns the index of the matched substring starting from the specified position",
                    "integer",
                    "varchar(x)",
                    List.of(Argument.value("integer")),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    insertArguments(POSITION, 3, 1L)),
            new Definition(
                    "regexp_position",
                    "Returns the index of the n-th matched substring starting from the specified position",
                    "integer",
                    "varchar(x)",
                    List.of(Argument.value("integer"), Argument.value("integer")),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    POSITION),
            new Definition(
                    "regexp_count",
                    "Returns the number of times that a pattern occurs in a string",
                    "bigint",
                    "varchar(x)",
                    List.of(),
                    Set.of("x"),
                    Map.of(),
                    FAIL_ON_NULL,
                    COUNT));

    private RegexpFunctions() {}

    /**
     * @param compiler compiles a pattern, failing with a {@link TrinoException} when the pattern is invalid
     * @param perInstance when true, partial evaluation validates the pattern at planning time and each compiled
     *         evaluator instance compiles its own {@link Regexp}; when false, the compiled {@link Regexp} is shared
     */
    public static SqlScalarFunction[] regexpFunctions(Function<Slice, Regexp> compiler, boolean perInstance)
    {
        requireNonNull(compiler, "compiler is null");
        ImmutableList.Builder<SqlScalarFunction> functions = ImmutableList.builderWithExpectedSize(DEFINITIONS.size() * 2);
        for (Definition definition : DEFINITIONS) {
            functions.add(new RegexpFunction(definition, "varchar", Optional.empty(), compiler, perInstance));
            functions.add(new RegexpFunction(definition, "char(p)", Optional.of("p"), compiler, perInstance));
        }
        return functions.build().toArray(SqlScalarFunction[]::new);
    }

    public static Regexp compile(Function<Slice, Regexp> compiler, int charLength, Slice pattern)
    {
        return compiler.apply(preparePattern(charLength, pattern));
    }

    public static Regexp compilePrepared(Function<Slice, Regexp> compiler, Slice preparedPattern)
    {
        return compiler.apply(preparedPattern);
    }

    public static ReplaceLambda newPerInstanceReplaceLambda(Function<Slice, Regexp> compiler, Slice preparedPattern)
    {
        return new ReplaceLambda(compiler.apply(preparedPattern));
    }

    private static Slice preparePattern(int charLength, Slice pattern)
    {
        return charLength < 0 ? pattern : padSpaces(pattern, charLength);
    }

    private static MethodHandle dynamicHandle(MethodHandle constantOperation, Function<Slice, Regexp> compiler, int charLength)
    {
        MethodHandle compilePattern = insertArguments(COMPILE, 0, compiler, charLength);
        // (Regexp, source, trailing...) -> (pattern, source, trailing...)
        MethodHandle filtered = filterArguments(constantOperation, 0, compilePattern);
        MethodType filteredType = filtered.type();
        int arity = filteredType.parameterCount();
        Class<?>[] reorderedParameters = new Class<?>[arity];
        int[] reorder = new int[arity];
        // Swap (pattern, source, trailing...) to (source, pattern, trailing...)
        reorderedParameters[0] = filteredType.parameterType(1);
        reorderedParameters[1] = filteredType.parameterType(0);
        reorder[0] = 1;
        reorder[1] = 0;
        for (int i = 2; i < arity; i++) {
            reorderedParameters[i] = filteredType.parameterType(i);
            reorder[i] = i;
        }
        return permuteArguments(filtered, methodType(filteredType.returnType(), reorderedParameters), reorder);
    }

    private record Argument(String sqlType, InvocationArgumentConvention convention)
    {
        private Argument
        {
            requireNonNull(sqlType, "sqlType is null");
            requireNonNull(convention, "convention is null");
        }

        private static Argument value(String sqlType)
        {
            return new Argument(sqlType, NEVER_NULL);
        }

        private static Argument lambda(String sqlType)
        {
            return new Argument(sqlType, FUNCTION);
        }
    }

    private record Definition(
            String name,
            String description,
            String returnType,
            String sourceType,
            List<Argument> trailingArguments,
            Set<String> numericVariables,
            Map<String, String> calculatedVariables,
            InvocationReturnConvention returnConvention,
            // (receiver, source, trailing arguments...), where receiver is ReplaceLambda when hasLambda else Regexp
            MethodHandle constantOperation)
    {
        private Definition
        {
            requireNonNull(name, "name is null");
            requireNonNull(description, "description is null");
            requireNonNull(returnType, "returnType is null");
            requireNonNull(sourceType, "sourceType is null");
            trailingArguments = ImmutableList.copyOf(requireNonNull(trailingArguments, "trailingArguments is null"));
            numericVariables = ImmutableSet.copyOf(requireNonNull(numericVariables, "numericVariables is null"));
            calculatedVariables = ImmutableMap.copyOf(requireNonNull(calculatedVariables, "calculatedVariables is null"));
            requireNonNull(returnConvention, "returnConvention is null");
            requireNonNull(constantOperation, "constantOperation is null");

            validateHandle(name, returnType, sourceType, trailingArguments, constantOperation);
        }

        private boolean hasLambda()
        {
            return trailingArguments.stream().anyMatch(argument -> argument.convention() == FUNCTION);
        }

        private static void validateHandle(
                String name,
                String returnType,
                String sourceType,
                List<Argument> trailingArguments,
                MethodHandle constantOperation)
        {
            long lambdaCount = trailingArguments.stream().filter(argument -> argument.convention() == FUNCTION).count();
            checkArgument(lambdaCount <= 1, "Definition %s declares more than one lambda argument", name);
            boolean hasLambda = lambdaCount > 0;

            ImmutableList.Builder<Class<?>> expectedParameters = ImmutableList.builderWithExpectedSize(2 + trailingArguments.size());
            expectedParameters.add(hasLambda ? ReplaceLambda.class : Regexp.class);
            expectedParameters.add(expectedJavaType(sourceType));
            for (Argument argument : trailingArguments) {
                expectedParameters.add(expectedJavaType(argument));
            }
            MethodType expectedType = methodType(expectedJavaType(returnType), expectedParameters.build());
            checkArgument(
                    constantOperation.type().equals(expectedType),
                    "Definition %s constantOperation expected %s, got %s",
                    name,
                    expectedType,
                    constantOperation.type());
        }

        private static Class<?> expectedJavaType(Argument argument)
        {
            if (argument.convention() == FUNCTION) {
                return UnaryFunctionInterface.class;
            }
            return expectedJavaType(argument.sqlType());
        }

        private static Class<?> expectedJavaType(String sqlType)
        {
            if (sqlType.equals("boolean")) {
                return boolean.class;
            }
            if (sqlType.equals("bigint") || sqlType.equals("integer")) {
                return long.class;
            }
            if (sqlType.equals("varchar") || sqlType.startsWith("varchar(")) {
                return Slice.class;
            }
            if (sqlType.startsWith("array(")) {
                return Block.class;
            }
            throw new IllegalArgumentException("Unexpected regexp SQL type: " + sqlType);
        }
    }

    private static final class RegexpFunction
            extends SqlScalarFunction
    {
        private final Definition definition;
        private final Function<Slice, Regexp> compiler;
        private final boolean perInstance;

        private RegexpFunction(
                Definition definition,
                String patternType,
                Optional<String> patternNumericVariable,
                Function<Slice, Regexp> compiler,
                boolean perInstance)
        {
            super(metadata(definition, patternType, patternNumericVariable));
            this.definition = definition;
            this.compiler = compiler;
            this.perInstance = perInstance;
        }

        private static FunctionMetadata metadata(Definition definition, String patternType, Optional<String> patternNumericVariable)
        {
            ImmutableSet.Builder<String> allNumericVariablesBuilder = ImmutableSet.<String>builder()
                    .addAll(definition.numericVariables())
                    .addAll(definition.calculatedVariables().keySet());
            patternNumericVariable.ifPresent(allNumericVariablesBuilder::add);
            Set<String> allNumericVariables = allNumericVariablesBuilder.build();

            Signature.Builder signature = Signature.builder()
                    .returnType(parseTypeTemplate(definition.returnType(), Set.of(), allNumericVariables))
                    .argumentType(parseTypeTemplate(definition.sourceType(), Set.of(), allNumericVariables))
                    .argumentType(parseTypeTemplate(patternType, Set.of(), allNumericVariables));
            for (Argument argument : definition.trailingArguments()) {
                signature.argumentType(parseTypeTemplate(argument.sqlType(), Set.of(), allNumericVariables));
            }
            for (String variable : definition.numericVariables()) {
                signature.numericVariable(variable);
            }
            patternNumericVariable.ifPresent(signature::numericVariable);
            definition.calculatedVariables().forEach((variable, expression) -> signature.numericVariable(variable, parseNumericExpression(expression)));

            FunctionMetadata.Builder metadata = FunctionMetadata.scalarBuilder(definition.name())
                    .signature(signature.build())
                    .description(definition.description());
            if (definition.returnConvention() == NULLABLE_RETURN) {
                metadata.nullable();
            }
            return metadata.build();
        }

        @Override
        public boolean supportsPartialEvaluation()
        {
            return true;
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            int charLength = boundSignature.getArgumentType(PATTERN_POSITION) instanceof CharType charType ? charType.getLength() : -1;

            InvocationReturnConvention returnConvention = definition.returnConvention();
            boolean hasLambda = definition.hasLambda();
            List<Class<?>> lambdaInterfaces = hasLambda ? ImmutableList.of(UnaryFunctionInterface.class) : ImmutableList.of();
            List<InvocationArgumentConvention> trailingConventions = definition.trailingArguments().stream()
                    .map(Argument::convention)
                    .toList();
            List<InvocationArgumentConvention> constantConventions = ImmutableList.<InvocationArgumentConvention>builder()
                    .add(NEVER_NULL)
                    .addAll(trailingConventions)
                    .build();
            List<InvocationArgumentConvention> rowConventions = ImmutableList.<InvocationArgumentConvention>builder()
                    .add(NEVER_NULL, NEVER_NULL)
                    .addAll(trailingConventions)
                    .build();

            SpecializedSqlScalarFunction nonConstantImplementation;
            if (hasLambda) {
                MethodHandle dynamicInstanceFactory = insertArguments(NEW_DYNAMIC_REPLACE_LAMBDA, 0, compiler, charLength);
                nonConstantImplementation = new ChoicesSpecializedSqlScalarFunction(
                        boundSignature,
                        returnConvention,
                        rowConventions,
                        lambdaInterfaces,
                        DYNAMIC_REPLACE_LAMBDA,
                        Optional.of(dynamicInstanceFactory));
            }
            else {
                nonConstantImplementation = new ChoicesSpecializedSqlScalarFunction(
                        boundSignature,
                        returnConvention,
                        rowConventions,
                        lambdaInterfaces,
                        dynamicHandle(definition.constantOperation(), compiler, charLength),
                        Optional.empty());
            }

            BoundSignature remainingBoundSignature = remainingSignature(boundSignature, PATTERN_POSITION);
            InvocationConvention actualConstantConvention = new InvocationConvention(constantConventions, returnConvention, false, true);

            Optional<MethodHandle> stateInstanceFactory;
            if (perInstance) {
                stateInstanceFactory = Optional.of(insertArguments(
                        hasLambda ? NEW_PER_INSTANCE_REPLACE_LAMBDA : COMPILE_PREPARED,
                        0,
                        compiler));
            }
            else {
                stateInstanceFactory = hasLambda ? Optional.of(NEW_REPLACE_LAMBDA) : Optional.empty();
            }

            return new SpecializedSqlScalarFunction()
            {
                @Override
                public ScalarFunctionImplementation getScalarFunctionImplementation(InvocationConvention invocationConvention)
                {
                    return nonConstantImplementation.getScalarFunctionImplementation(invocationConvention);
                }

                @Override
                public Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
                {
                    Optional<Constant> patternConstant = context.getConstant(PATTERN_POSITION);
                    if (patternConstant.isEmpty() || patternConstant.orElseThrow().getValue() == null) {
                        return Optional.empty();
                    }

                    Slice preparedPattern = preparePattern(charLength, (Slice) patternConstant.orElseThrow().getValue());
                    Regexp compiled;
                    try {
                        compiled = compiler.apply(preparedPattern);
                    }
                    catch (TrinoException _) {
                        // Invalid patterns must only fail when a row is evaluated
                        return Optional.empty();
                    }

                    // For per-instance libraries (e.g. RE2J), store only the validated pattern slice so
                    // each compiled evaluator creates its own mutable Regexp instance.
                    Object state = perInstance ? preparedPattern : compiled;
                    return Optional.of(new PartialEvaluationResult.PartiallyEvaluated(PATTERN_POSITIONS, state, false));
                }

                @Override
                public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention remainingConvention)
                {
                    checkArgument(constantPositions.equals(PATTERN_POSITIONS), "Unexpected constant positions: %s", constantPositions);
                    return PartiallyEvaluatedSqlScalarFunction.adaptPartiallyEvaluatedImplementation(
                            remainingBoundSignature,
                            remainingConvention,
                            actualConstantConvention,
                            definition.constantOperation(),
                            stateInstanceFactory,
                            lambdaInterfaces);
                }
            };
        }
    }

    /**
     * Holds the per-instance state needed to call a lambda for each match with a constant pattern.
     */
    public static final class ReplaceLambda
    {
        private final Regexp regexp;
        private final BufferedArrayValueBuilder arrayValueBuilder = BufferedArrayValueBuilder.createBuffered(VARCHAR_ARRAY);

        public ReplaceLambda(Regexp regexp)
        {
            this.regexp = requireNonNull(regexp, "regexp is null");
        }

        public Slice replace(Slice source, UnaryFunctionInterface replacer)
        {
            return regexp.replace(source, replacer, arrayValueBuilder);
        }
    }

    /**
     * Holds the per-instance array builder needed to call a lambda for each match with a dynamic pattern.
     */
    public static final class DynamicReplaceLambda
    {
        private final Function<Slice, Regexp> compiler;
        private final int charLength;
        private final BufferedArrayValueBuilder arrayValueBuilder = BufferedArrayValueBuilder.createBuffered(VARCHAR_ARRAY);

        public DynamicReplaceLambda(Function<Slice, Regexp> compiler, int charLength)
        {
            this.compiler = requireNonNull(compiler, "compiler is null");
            this.charLength = charLength;
        }

        public Slice replace(Slice source, Slice pattern, UnaryFunctionInterface replacer)
        {
            return compile(compiler, charLength, pattern).replace(source, replacer, arrayValueBuilder);
        }
    }
}
