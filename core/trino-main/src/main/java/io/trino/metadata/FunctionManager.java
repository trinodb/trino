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

import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.errorprone.annotations.FormatMethod;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.FeaturesConfig;
import io.trino.cache.NonEvictableCache;
import io.trino.connector.CatalogHandle;
import io.trino.connector.CatalogServiceProvider;
import io.trino.connector.system.GlobalSystemConnector;
import io.trino.metadata.ResolvedFunction.PartialApplication;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.expression.Constant;
import io.trino.spi.function.AggregationImplementation;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.InOut;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.PartialEvaluationContext;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.function.WindowFunctionSupplier;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperators;
import io.trino.type.BlockTypeOperators;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.primitives.Primitives.wrap;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.metadata.LanguageFunctionManager.isTrinoSqlLanguageFunction;
import static io.trino.spi.NodeVersion.UNKNOWN;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static java.lang.String.format;
import static java.time.Duration.ofHours;
import static java.util.Objects.requireNonNull;

public class FunctionManager
{
    private static final Logger log = Logger.get(FunctionManager.class);
    private static final boolean ASSERTIONS_ENABLED = FunctionManager.class.desiredAssertionStatus();
    private static final MethodHandle NEVER_FAILS_VIOLATED;

    static {
        try {
            NEVER_FAILS_VIOLATED = MethodHandles.lookup().findStatic(
                    FunctionManager.class,
                    "neverFailsViolated",
                    MethodType.methodType(RuntimeException.class, String.class, Throwable.class));
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final NonEvictableCache<FunctionKey, ScalarFunctionImplementation> specializedScalarCache;
    private final NonEvictableCache<ColumnarFunctionKey, Optional<ColumnarScalarFunction>> specializedColumnarScalarCache;
    private final NonEvictableCache<ResolvedFunction, AggregationImplementation> specializedAggregationCache;
    private final NonEvictableCache<ResolvedFunction, WindowFunctionSupplier> specializedWindowCache;
    private final FunctionDependencies emptyFunctionDependencies;

    private final CatalogServiceProvider<FunctionProvider> functionProviders;
    private final GlobalFunctionCatalog globalFunctionCatalog;
    private final LanguageFunctionProvider languageFunctionProvider;

    @Inject
    public FunctionManager(CatalogServiceProvider<FunctionProvider> functionProviders, GlobalFunctionCatalog globalFunctionCatalog, LanguageFunctionProvider languageFunctionProvider)
    {
        specializedScalarCache = buildNonEvictableCache(CacheBuilder.newBuilder()
                .maximumSize(1000)
                .expireAfterWrite(ofHours(1)));

        specializedColumnarScalarCache = buildNonEvictableCache(CacheBuilder.newBuilder()
                .maximumSize(1000)
                .expireAfterWrite(ofHours(1)));

        specializedAggregationCache = buildNonEvictableCache(CacheBuilder.newBuilder()
                .maximumSize(1000)
                .expireAfterWrite(ofHours(1)));

        specializedWindowCache = buildNonEvictableCache(CacheBuilder.newBuilder()
                .maximumSize(1000)
                .expireAfterWrite(ofHours(1)));

        emptyFunctionDependencies = new InternalFunctionDependencies(this::getScalarFunctionImplementation, ImmutableMap.of(), ImmutableSet.of());

        this.functionProviders = requireNonNull(functionProviders, "functionProviders is null");
        this.globalFunctionCatalog = requireNonNull(globalFunctionCatalog, "globalFunctionCatalog is null");
        this.languageFunctionProvider = requireNonNull(languageFunctionProvider, "functionProvider is null");
    }

    public ScalarFunctionImplementation getScalarFunctionImplementation(ResolvedFunction resolvedFunction, InvocationConvention invocationConvention)
    {
        try {
            return uncheckedCacheGet(
                    specializedScalarCache,
                    FunctionKey.from(resolvedFunction, invocationConvention),
                    () -> getScalarFunctionImplementationInternal(resolvedFunction, invocationConvention));
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new RuntimeException(e.getCause());
        }
    }

    ScalarFunctionImplementation getOriginalScalarFunctionImplementation(ResolvedFunction resolvedFunction, InvocationConvention invocationConvention)
    {
        if (resolvedFunction.partialApplication().isEmpty()) {
            return getScalarFunctionImplementation(resolvedFunction, invocationConvention);
        }
        try {
            return uncheckedCacheGet(
                    specializedScalarCache,
                    FunctionKey.forOriginal(resolvedFunction, invocationConvention),
                    () -> getOriginalScalarFunctionImplementationInternal(resolvedFunction, invocationConvention));
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new RuntimeException(e.getCause());
        }
    }

    public boolean supportsPartialEvaluation(ResolvedFunction resolvedFunction)
    {
        return !isTrinoSqlLanguageFunction(resolvedFunction.functionId())
                && getFunctionProvider(resolvedFunction).supportsPartialEvaluation(resolvedFunction.functionId());
    }

    public Optional<PartialEvaluationResult> partiallyEvaluate(
            ResolvedFunction resolvedFunction,
            List<Optional<Constant>> constantArguments)
    {
        if (!supportsPartialEvaluation(resolvedFunction)) {
            return Optional.empty();
        }
        BoundSignature originalSignature = resolvedFunction.originalSignature();
        checkArgument(
                originalSignature.getArity() == constantArguments.size(),
                "Expected %s argument slots for %s, but got %s",
                originalSignature.getArity(),
                originalSignature,
                constantArguments.size());

        for (int index = 0; index < constantArguments.size(); index++) {
            Optional<Constant> constant = constantArguments.get(index);
            if (constant.isPresent()) {
                Constant value = constant.orElseThrow();
                checkArgument(
                        value.getType().equals(originalSignature.getArgumentType(index)),
                        "Expected constant argument %s of %s to have type %s, but got %s",
                        index,
                        originalSignature,
                        originalSignature.getArgumentType(index),
                        value.getType());
            }
        }

        try {
            return invokePartiallyEvaluate(resolvedFunction, originalSignature, constantArguments);
        }
        catch (RuntimeException e) {
            if (e instanceof TrinoException trinoException
                    && trinoException.getErrorCode().equals(FUNCTION_IMPLEMENTATION_ERROR.toErrorCode())) {
                throw trinoException;
            }
            log.debug(e, "Partial evaluation failed for %s; falling back to canonical implementation", originalSignature);
            return Optional.empty();
        }
    }

    public Object requirePartialEvaluationState(ResolvedFunction resolvedFunction)
    {
        PartialApplication application = resolvedFunction.partialApplication()
                .orElseThrow(() -> new IllegalArgumentException("Function is not partially evaluated: " + resolvedFunction));
        BoundSignature originalSignature = application.originalSignature();
        Set<Integer> constantPositions = application.boundArguments().keySet();
        List<Optional<Constant>> maskedConstants = maskBoundConstants(originalSignature.getArity(), constantPositions, ImmutableList.copyOf(application.boundArguments().values()));

        Optional<PartialEvaluationResult> result;
        try {
            result = invokePartiallyEvaluate(resolvedFunction, originalSignature, maskedConstants);
        }
        catch (RuntimeException e) {
            if (e instanceof TrinoException trinoException
                    && trinoException.getErrorCode().equals(FUNCTION_IMPLEMENTATION_ERROR.toErrorCode())) {
                throw trinoException;
            }
            throw new TrinoException(
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Failed to rebuild partial evaluation state for %s with bound arguments %s".formatted(originalSignature, constantPositions),
                    e);
        }
        if (result.isPresent()
                && result.orElseThrow() instanceof PartialEvaluationResult.PartiallyEvaluated specialized
                && specialized.constantPositions().equals(constantPositions)) {
            return specialized.state();
        }
        throw new TrinoException(
                FUNCTION_IMPLEMENTATION_ERROR,
                "Partial evaluation of %s did not return state for bound arguments %s".formatted(originalSignature, constantPositions));
    }

    public Optional<Object> computePartialEvaluationState(ResolvedFunction resolvedFunction, List<Constant> constantValues)
    {
        if (resolvedFunction.partialApplication().isEmpty()) {
            return Optional.empty();
        }
        PartialApplication application = resolvedFunction.partialApplication().orElseThrow();
        Set<Integer> constantPositions = application.boundArguments().keySet();
        checkArgument(
                constantPositions.size() == constantValues.size(),
                "Expected %s constant values for %s, but got %s",
                constantPositions.size(),
                application.originalSignature(),
                constantValues.size());
        List<Optional<Constant>> maskedConstants = maskBoundConstants(application.originalSignature().getArity(), constantPositions, constantValues);
        Optional<PartialEvaluationResult> result = partiallyEvaluate(resolvedFunction, maskedConstants);
        if (result.isPresent()
                && result.orElseThrow() instanceof PartialEvaluationResult.PartiallyEvaluated specialized
                && specialized.constantPositions().equals(constantPositions)) {
            return Optional.of(specialized.state());
        }
        return Optional.empty();
    }

    private Optional<PartialEvaluationResult> invokePartiallyEvaluate(
            ResolvedFunction resolvedFunction,
            BoundSignature originalSignature,
            List<Optional<Constant>> constantArguments)
    {
        Optional<PartialEvaluationResult> result = getFunctionProvider(resolvedFunction).partiallyEvaluate(
                resolvedFunction.functionId(),
                originalSignature,
                getFunctionDependencies(resolvedFunction),
                new PartialEvaluationContext(constantArguments));
        result.ifPresent(value -> verifyPartialEvaluationResult(originalSignature, constantArguments, value));
        return result;
    }

    private static List<Optional<Constant>> maskBoundConstants(int arity, Set<Integer> constantPositions, List<Constant> constantValues)
    {
        List<Optional<Constant>> maskedConstants = new ArrayList<>(Collections.nCopies(arity, Optional.empty()));
        int index = 0;
        for (int position : constantPositions) {
            maskedConstants.set(position, Optional.of(constantValues.get(index++)));
        }
        return maskedConstants;
    }

    private ScalarFunctionImplementation getScalarFunctionImplementationInternal(ResolvedFunction resolvedFunction, InvocationConvention invocationConvention)
    {
        ScalarFunctionImplementation scalarFunctionImplementation;
        boolean hasPartialEvaluationState = resolvedFunction.partialApplication().isPresent();
        if (hasPartialEvaluationState) {
            PartialApplication application = resolvedFunction.partialApplication().orElseThrow();
            scalarFunctionImplementation = getFunctionProvider(resolvedFunction).getPartiallyEvaluatedScalarFunctionImplementation(
                    resolvedFunction.functionId(),
                    application.originalSignature(),
                    getFunctionDependencies(resolvedFunction),
                    application.boundArguments().keySet(),
                    invocationConvention);
        }
        else if (isTrinoSqlLanguageFunction(resolvedFunction.functionId())) {
            scalarFunctionImplementation = languageFunctionProvider.specialize(resolvedFunction.functionId(), invocationConvention, this);
        }
        else {
            FunctionDependencies functionDependencies = getFunctionDependencies(resolvedFunction);
            scalarFunctionImplementation = getFunctionProvider(resolvedFunction).getScalarFunctionImplementation(
                    resolvedFunction.functionId(),
                    resolvedFunction.signature(),
                    functionDependencies,
                    invocationConvention);
        }

        verifyMethodHandleSignature(resolvedFunction.signature(), scalarFunctionImplementation, invocationConvention, hasPartialEvaluationState);
        if (ASSERTIONS_ENABLED && resolvedFunction.neverFails()) {
            scalarFunctionImplementation = reportIfNeverFailsViolated(resolvedFunction, scalarFunctionImplementation);
        }
        return scalarFunctionImplementation;
    }

    private ScalarFunctionImplementation getOriginalScalarFunctionImplementationInternal(ResolvedFunction resolvedFunction, InvocationConvention invocationConvention)
    {
        BoundSignature originalSignature = resolvedFunction.originalSignature();
        ScalarFunctionImplementation scalarFunctionImplementation = getFunctionProvider(resolvedFunction).getScalarFunctionImplementation(
                resolvedFunction.functionId(),
                originalSignature,
                getFunctionDependencies(resolvedFunction),
                invocationConvention);
        verifyMethodHandleSignature(originalSignature, scalarFunctionImplementation, invocationConvention, false);
        return scalarFunctionImplementation;
    }

    public Optional<ColumnarScalarFunction> getColumnarScalarFunction(ResolvedFunction resolvedFunction)
    {
        if (isTrinoSqlLanguageFunction(resolvedFunction.functionId())) {
            return Optional.empty();
        }

        try {
            return uncheckedCacheGet(
                    specializedColumnarScalarCache,
                    ColumnarFunctionKey.from(resolvedFunction),
                    () -> getColumnarScalarFunctionInternal(resolvedFunction));
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new RuntimeException(e.getCause());
        }
    }

    private Optional<ColumnarScalarFunction> getColumnarScalarFunctionInternal(ResolvedFunction resolvedFunction)
    {
        BoundSignature signature = resolvedFunction.originalSignature();
        Optional<ColumnarScalarFunction> implementation = getFunctionProvider(resolvedFunction).getColumnarScalarFunction(
                resolvedFunction.functionId(),
                signature,
                getFunctionDependencies(resolvedFunction));
        if (ASSERTIONS_ENABLED && resolvedFunction.neverFails()) {
            implementation = implementation.map(delegate -> (session, arguments, selectedPositions) -> {
                try {
                    return delegate.evaluate(session, arguments, selectedPositions);
                }
                catch (Throwable throwable) {
                    throw neverFailsViolated(signature.toString(), throwable);
                }
            });
        }
        return implementation;
    }

    private static ScalarFunctionImplementation reportIfNeverFailsViolated(ResolvedFunction resolvedFunction, ScalarFunctionImplementation scalarFunctionImplementation)
    {
        MethodHandle wrapped = wrapNeverFails(resolvedFunction, scalarFunctionImplementation.getMethodHandle());
        Optional<MethodHandle> wrappedInstanceFactory = scalarFunctionImplementation.getInstanceFactory()
                .map(factory -> wrapNeverFails(resolvedFunction, factory));

        return ScalarFunctionImplementation.builder()
                .methodHandle(wrapped)
                .instanceFactory(wrappedInstanceFactory)
                .lambdaInterfaces(scalarFunctionImplementation.getLambdaInterfaces())
                .build();
    }

    private static MethodHandle wrapNeverFails(ResolvedFunction resolvedFunction, MethodHandle target)
    {
        MethodHandle thrower = MethodHandles.throwException(target.type().returnType(), RuntimeException.class);
        MethodHandle constructViolation = MethodHandles.insertArguments(NEVER_FAILS_VIOLATED, 0, resolvedFunction.signature().toString());
        MethodHandle throwViolation = MethodHandles.filterArguments(thrower, 0, constructViolation);
        return MethodHandles.catchException(target, Throwable.class, throwViolation);
    }

    private static RuntimeException neverFailsViolated(String signature, Throwable callException)
    {
        RuntimeException failure = new IllegalStateException("Function %s declared as never failing threw %s".formatted(signature, callException));
        // Preserve failure, but not as a cause, to make sure violation is not overlooked in tests
        failure.addSuppressed(callException);
        return failure;
    }

    public AggregationImplementation getAggregationImplementation(ResolvedFunction resolvedFunction)
    {
        try {
            return uncheckedCacheGet(specializedAggregationCache, resolvedFunction, () -> getAggregationImplementationInternal(resolvedFunction));
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new RuntimeException(e.getCause());
        }
    }

    private AggregationImplementation getAggregationImplementationInternal(ResolvedFunction resolvedFunction)
    {
        FunctionDependencies functionDependencies = getFunctionDependencies(resolvedFunction);
        return getFunctionProvider(resolvedFunction).getAggregationImplementation(
                resolvedFunction.functionId(),
                resolvedFunction.signature(),
                functionDependencies);
    }

    public WindowFunctionSupplier getWindowFunctionSupplier(ResolvedFunction resolvedFunction)
    {
        try {
            return uncheckedCacheGet(specializedWindowCache, resolvedFunction, () -> getWindowFunctionSupplierInternal(resolvedFunction));
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new RuntimeException(e.getCause());
        }
    }

    private WindowFunctionSupplier getWindowFunctionSupplierInternal(ResolvedFunction resolvedFunction)
    {
        FunctionDependencies functionDependencies = getFunctionDependencies(resolvedFunction);
        return getFunctionProvider(resolvedFunction).getWindowFunctionSupplier(
                resolvedFunction.functionId(),
                resolvedFunction.signature(),
                functionDependencies);
    }

    public TableFunctionProcessorProvider getTableFunctionProcessorProvider(TableFunctionHandle tableFunctionHandle)
    {
        CatalogHandle catalogHandle = tableFunctionHandle.catalogHandle();

        FunctionProvider provider;
        if (catalogHandle.equals(GlobalSystemConnector.CATALOG_HANDLE)) {
            provider = globalFunctionCatalog;
        }
        else {
            provider = functionProviders.getService(catalogHandle);
            checkArgument(provider != null, "No function provider for catalog: '%s'", catalogHandle);
        }

        return provider.getTableFunctionProcessorProviderFactory(tableFunctionHandle.functionHandle()).createTableFunctionProcessorProvider();
    }

    private FunctionDependencies getFunctionDependencies(ResolvedFunction resolvedFunction)
    {
        if (resolvedFunction.typeDependencies().isEmpty() && resolvedFunction.functionDependencies().isEmpty()) {
            return emptyFunctionDependencies;
        }
        return new InternalFunctionDependencies(this::getScalarFunctionImplementation, resolvedFunction.typeDependencies(), resolvedFunction.functionDependencies());
    }

    private FunctionProvider getFunctionProvider(ResolvedFunction resolvedFunction)
    {
        if (resolvedFunction.catalogHandle().equals(GlobalSystemConnector.CATALOG_HANDLE)) {
            return globalFunctionCatalog;
        }

        return functionProviders.getService(resolvedFunction.catalogHandle());
    }

    private static void verifyMethodHandleSignature(
            BoundSignature boundSignature,
            ScalarFunctionImplementation scalarFunctionImplementation,
            InvocationConvention convention,
            boolean hasPartialEvaluationState)
    {
        MethodHandle methodHandle = scalarFunctionImplementation.getMethodHandle();
        MethodType methodType = methodHandle.type();

        checkArgument(convention.getArgumentConventions().size() == boundSignature.getArgumentTypes().size(),
                "Expected %s arguments, but got %s",
                boundSignature.getArgumentTypes().size(),
                convention.getArgumentConventions().size());

        long expectedParameterCount = convention.getArgumentConventions().stream()
                .mapToInt(InvocationArgumentConvention::getParameterCount)
                .sum();
        expectedParameterCount += methodType.parameterList().stream().filter(ConnectorSession.class::equals).count();
        expectedParameterCount += convention.getReturnConvention().getParameterCount();
        if (hasPartialEvaluationState || scalarFunctionImplementation.getInstanceFactory().isPresent()) {
            expectedParameterCount++;
        }
        checkArgument(expectedParameterCount == methodType.parameterCount(),
                "Expected %s method parameters, but got %s",
                expectedParameterCount,
                methodType.parameterCount());

        int parameterIndex = 0;
        if (scalarFunctionImplementation.getInstanceFactory().isPresent()) {
            verifyFunctionSignature(convention.supportsInstanceFactory(), "Method requires instance factory, but calling convention does not support an instance factory");
            MethodHandle factoryMethod = scalarFunctionImplementation.getInstanceFactory().orElseThrow();
            int expectedFactoryParams = hasPartialEvaluationState ? 1 : 0;
            verifyFunctionSignature(
                    factoryMethod.type().parameterCount() == expectedFactoryParams,
                    "Expected instance factory to have %s parameters, but got %s",
                    expectedFactoryParams,
                    factoryMethod.type().parameterCount());
            verifyFunctionSignature(methodType.parameterType(parameterIndex).equals(factoryMethod.type().returnType()), "Invalid return type");
            parameterIndex++;
        }
        else if (hasPartialEvaluationState) {
            parameterIndex++;
        }

        int lambdaArgumentIndex = 0;
        for (int argumentIndex = 0; argumentIndex < boundSignature.getArgumentTypes().size(); argumentIndex++) {
            // skip session parameters
            while (methodType.parameterType(parameterIndex).equals(ConnectorSession.class)) {
                verifyFunctionSignature(convention.supportsSession(), "Method requires session, but calling convention does not support session");
                parameterIndex++;
            }

            Class<?> parameterType = methodType.parameterType(parameterIndex);
            Type argumentType = boundSignature.getArgumentTypes().get(argumentIndex);
            InvocationArgumentConvention argumentConvention = convention.getArgumentConvention(argumentIndex);
            switch (argumentConvention) {
                case NEVER_NULL -> {
                    verifyFunctionSignature(parameterType.isAssignableFrom(argumentType.getJavaType()),
                            "Expected argument type to be %s, but is %s",
                            argumentType,
                            parameterType);
                }
                case NULL_FLAG -> {
                    verifyFunctionSignature(parameterType.isAssignableFrom(argumentType.getJavaType()),
                            "Expected argument type to be %s, but is %s",
                            argumentType.getJavaType(),
                            parameterType);
                    verifyFunctionSignature(methodType.parameterType(parameterIndex + 1).equals(boolean.class),
                            "Expected null flag parameter to be followed by a boolean parameter");
                }
                case BOXED_NULLABLE -> {
                    verifyFunctionSignature(parameterType.isAssignableFrom(wrap(argumentType.getJavaType())),
                            "Expected argument type to be %s, but is %s",
                            wrap(argumentType.getJavaType()),
                            parameterType);
                }
                case BLOCK_POSITION_NOT_NULL, BLOCK_POSITION -> {
                    verifyFunctionSignature(parameterType.equals(Block.class) && methodType.parameterType(parameterIndex + 1).equals(int.class),
                            "Expected %s argument types to be Block and int",
                            argumentConvention);
                }
                case VALUE_BLOCK_POSITION, VALUE_BLOCK_POSITION_NOT_NULL -> {
                    verifyFunctionSignature(ValueBlock.class.isAssignableFrom(parameterType) && methodType.parameterType(parameterIndex + 1).equals(int.class),
                            "Expected %s argument types to be ValueBlock and int",
                            argumentConvention);
                }
                case FLAT -> {
                    verifyFunctionSignature(parameterType.equals(byte[].class) &&
                                    methodType.parameterType(parameterIndex + 1).equals(int.class) &&
                                    methodType.parameterType(parameterIndex + 2).equals(byte[].class) &&
                                    methodType.parameterType(parameterIndex + 3).equals(int.class),
                            "Expected FLAT argument types to be byte[], int, byte[], int");
                }
                case IN_OUT -> verifyFunctionSignature(parameterType.equals(InOut.class), "Expected IN_OUT argument type to be InOut");
                case FUNCTION -> {
                    verifyFunctionSignature(lambdaArgumentIndex < scalarFunctionImplementation.getLambdaInterfaces().size(),
                            "Expected %d lambdaInterface(s) in ScalarFunctionImplementation but %s interfaces are declared",
                            lambdaArgumentIndex + 1,
                            scalarFunctionImplementation.getLambdaInterfaces().size());
                    Class<?> lambdaInterface = scalarFunctionImplementation.getLambdaInterfaces().get(lambdaArgumentIndex);
                    verifyFunctionSignature(parameterType.equals(lambdaInterface),
                            "Expected function interface to be %s, but is %s",
                            lambdaInterface,
                            parameterType);
                    lambdaArgumentIndex++;
                }
                default -> throw new UnsupportedOperationException("Unknown argument convention: " + argumentConvention);
            }
            parameterIndex += argumentConvention.getParameterCount();
        }

        Type returnType = boundSignature.getReturnType();
        switch (convention.getReturnConvention()) {
            case DEFAULT_ON_NULL, FAIL_ON_NULL -> {
                verifyFunctionSignature(methodType.returnType().isAssignableFrom(returnType.getJavaType()),
                        "Expected return type to be %s, but is %s",
                        returnType.getJavaType(),
                        methodType.returnType());
            }
            case NULLABLE_RETURN -> {
                verifyFunctionSignature(methodType.returnType().isAssignableFrom(wrap(returnType.getJavaType())),
                        "Expected return type to be %s, but is %s",
                        returnType.getJavaType(),
                        wrap(methodType.returnType()));
            }
            case BLOCK_BUILDER -> {
                verifyFunctionSignature(methodType.lastParameterType().equals(BlockBuilder.class),
                        "Expected last argument type to be BlockBuilder, but is %s",
                        methodType.lastParameterType());
                verifyFunctionSignature(methodType.returnType().equals(void.class),
                        "Expected return type to be void, but is %s",
                        methodType.returnType());
            }
            case FLAT_RETURN -> {
                List<Class<?>> parameters = methodType.parameterList();
                parameters = parameters.subList(parameters.size() - 4, parameters.size());
                verifyFunctionSignature(parameters.equals(List.of(byte[].class, int.class, byte[].class, int.class)),
                        "Expected last argument types to be (byte[], int, byte[], int), but is %s",
                        methodType);
                verifyFunctionSignature(methodType.returnType().equals(void.class),
                        "Expected return type to be void, but is %s",
                        methodType.returnType());
            }
            default -> throw new UnsupportedOperationException("Unknown return convention: " + convention.getReturnConvention());
        }
    }

    private static void verifyPartialEvaluationResult(
            BoundSignature boundSignature,
            List<Optional<Constant>> constantArguments,
            PartialEvaluationResult result)
    {
        switch (result) {
            case PartialEvaluationResult.Identity(int argumentIndex) -> {
                verifyFunctionSignature(
                        argumentIndex < boundSignature.getArity(),
                        "Invalid identity argument index %s for %s",
                        argumentIndex,
                        boundSignature);
                verifyFunctionSignature(
                        boundSignature.getArgumentType(argumentIndex).equals(boundSignature.getReturnType()),
                        "Identity argument %s of %s has type %s, which does not match return type %s",
                        argumentIndex,
                        boundSignature,
                        boundSignature.getArgumentType(argumentIndex),
                        boundSignature.getReturnType());
            }
            case PartialEvaluationResult.PartiallyEvaluated(Set<Integer> constantPositions, Object _, boolean _) -> {
                for (int argumentIndex : constantPositions) {
                    verifyFunctionSignature(
                            argumentIndex < boundSignature.getArity(),
                            "Invalid consumed argument index %s for %s",
                            argumentIndex,
                            boundSignature);
                    verifyFunctionSignature(
                            constantArguments.get(argumentIndex).isPresent(),
                            "Consumed argument %s of %s is not constant",
                            argumentIndex,
                            boundSignature);
                }
            }
        }
    }

    @FormatMethod
    private static void verifyFunctionSignature(boolean check, String message, Object... args)
    {
        if (!check) {
            throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, format(message, args));
        }
    }

    private record FunctionKey(
            CatalogHandle catalogHandle,
            FunctionId functionId,
            BoundSignature originalSignature,
            Set<Integer> boundPositions,
            boolean neverFails,
            Map<TypeDescriptor, Type> typeDependencies,
            Set<ResolvedFunction> functionDependencies,
            InvocationConvention invocationConvention)
    {
        private static FunctionKey from(ResolvedFunction resolvedFunction, InvocationConvention invocationConvention)
        {
            Set<Integer> boundPositions = resolvedFunction.partialApplication()
                    .map(application -> application.boundArguments().keySet())
                    .orElse(Set.of());
            return new FunctionKey(
                    resolvedFunction.catalogHandle(),
                    resolvedFunction.functionId(),
                    resolvedFunction.originalSignature(),
                    boundPositions,
                    resolvedFunction.neverFails(),
                    resolvedFunction.typeDependencies(),
                    resolvedFunction.functionDependencies(),
                    requireNonNull(invocationConvention, "invocationConvention is null"));
        }

        private static FunctionKey forOriginal(ResolvedFunction resolvedFunction, InvocationConvention invocationConvention)
        {
            return new FunctionKey(
                    resolvedFunction.catalogHandle(),
                    resolvedFunction.functionId(),
                    resolvedFunction.originalSignature(),
                    Set.of(),
                    false,
                    resolvedFunction.typeDependencies(),
                    resolvedFunction.functionDependencies(),
                    requireNonNull(invocationConvention, "invocationConvention is null"));
        }
    }

    private record ColumnarFunctionKey(
            CatalogHandle catalogHandle,
            FunctionId functionId,
            BoundSignature originalSignature,
            boolean neverFails,
            Map<TypeDescriptor, Type> typeDependencies,
            Set<ResolvedFunction> functionDependencies)
    {
        private static ColumnarFunctionKey from(ResolvedFunction resolvedFunction)
        {
            return new ColumnarFunctionKey(
                    resolvedFunction.catalogHandle(),
                    resolvedFunction.functionId(),
                    resolvedFunction.originalSignature(),
                    resolvedFunction.neverFails(),
                    resolvedFunction.typeDependencies(),
                    resolvedFunction.functionDependencies());
        }
    }

    private static class DefaultTestingFunctionManagerHolder
    {
        private static final FunctionManager INSTANCE = createInstance();

        private static FunctionManager createInstance()
        {
            TypeOperators typeOperators = new TypeOperators();
            GlobalFunctionCatalog functionCatalog = new GlobalFunctionCatalog(
                    () -> { throw new UnsupportedOperationException(); },
                    () -> { throw new UnsupportedOperationException(); },
                    () -> { throw new UnsupportedOperationException(); });
            functionCatalog.addFunctions(SystemFunctionBundle.create(new FeaturesConfig(), typeOperators, new BlockTypeOperators(typeOperators), UNKNOWN));
            return new FunctionManager(CatalogServiceProvider.fail(), functionCatalog, LanguageFunctionProvider.DISABLED);
        }
    }

    /**
     * Returns a shared {@link FunctionManager} backed by the default system functions.
     */
    public static FunctionManager createTestingFunctionManager()
    {
        return DefaultTestingFunctionManagerHolder.INSTANCE;
    }
}
