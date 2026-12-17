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
import com.google.common.collect.ImmutableSet;
import io.airlift.log.Logger;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction.ScalarImplementationChoice;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.expression.Constant;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.PartialEvaluationContext;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.FUNCTION_NOT_FOUND;
import static java.util.Comparator.comparing;
import static java.util.Comparator.comparingInt;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

public final class PartiallyEvaluatedSqlScalarFunction
        implements SpecializedSqlScalarFunction
{
    private static final Logger log = Logger.get(PartiallyEvaluatedSqlScalarFunction.class);
    private static final Comparator<Set<Integer>> CONSTANT_POSITIONS_COMPARATOR =
            comparingInt(Set<Integer>::size).reversed()
                    .thenComparing(positions -> positions.stream().mapToInt(Integer::intValue).sorted().toArray(), Arrays::compare);

    private final BoundSignature canonicalSignature;
    private final SpecializedSqlScalarFunction canonicalImplementation;
    private final List<Evaluator> partialEvaluators;
    private final List<Specialization> specializations;
    private final Map<Set<Integer>, Specialization> specializationsByPositions;

    public PartiallyEvaluatedSqlScalarFunction(
            BoundSignature canonicalSignature,
            SpecializedSqlScalarFunction canonicalImplementation,
            List<Evaluator> partialEvaluators,
            List<Specialization> specializations)
    {
        this.canonicalSignature = requireNonNull(canonicalSignature, "canonicalSignature is null");
        this.canonicalImplementation = requireNonNull(canonicalImplementation, "canonicalImplementation is null");
        this.partialEvaluators = partialEvaluators.stream()
                .sorted(comparing(Evaluator::constantPositions, CONSTANT_POSITIONS_COMPARATOR))
                .collect(toImmutableList());
        this.specializations = specializations.stream()
                .sorted(comparing(Specialization::constantPositions, CONSTANT_POSITIONS_COMPARATOR))
                .collect(toImmutableList());
        this.specializationsByPositions = this.specializations.stream()
                .collect(toImmutableMap(Specialization::constantPositions, identity()));
    }

    @Override
    public ScalarFunctionImplementation getScalarFunctionImplementation(InvocationConvention invocationConvention)
    {
        return canonicalImplementation.getScalarFunctionImplementation(invocationConvention);
    }

    @Override
    public Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
    {
        List<Optional<Constant>> arguments = context.arguments();
        for (Evaluator evaluator : partialEvaluators) {
            if (!allConstantsPresent(evaluator.constantPositions(), arguments)) {
                continue;
            }
            Object[] constantValues = extractConstantValues(evaluator.parameterConstantPositions(), arguments);
            if (!nullsAllowed(constantValues, evaluator.parameterNullable())) {
                continue;
            }
            Optional<Object> evaluated = tryInvoke(
                    () -> evaluator.methodHandle().invokeWithArguments(constantValues),
                    () -> "@PartialEvaluator method [%s] for %s failed; trying remaining candidates".formatted(evaluator.description(), canonicalSignature));
            if (evaluated.isEmpty()) {
                continue;
            }
            if (!(evaluated.orElseThrow() instanceof Optional<?> optional)) {
                throw new TrinoException(
                        FUNCTION_IMPLEMENTATION_ERROR,
                        "@PartialEvaluator method [%s] for %s must return Optional<PartialEvaluationResult.Identity>, but returned %s".formatted(
                                evaluator.description(),
                                canonicalSignature,
                                evaluated.orElseThrow().getClass().getName()));
            }
            if (optional.isPresent()) {
                Object value = optional.orElseThrow();
                if (!(value instanceof PartialEvaluationResult.Identity identity)) {
                    throw new TrinoException(
                            FUNCTION_IMPLEMENTATION_ERROR,
                            "@PartialEvaluator method [%s] for %s must return PartialEvaluationResult.Identity, but returned %s".formatted(
                                    evaluator.description(),
                                    canonicalSignature,
                                    value.getClass().getName()));
                }
                return Optional.of(identity);
            }
        }

        for (Specialization specialization : specializations) {
            if (!allConstantsPresent(specialization.constantPositions(), arguments)) {
                continue;
            }

            Object[] constantValues = extractConstantValues(specialization.constructorConstantPositions(), arguments);
            if (!nullsAllowed(constantValues, specialization.constructorConstantNullable())) {
                continue;
            }
            Optional<Object> instance = tryInvoke(
                    () -> specialization.stateInstanceFactory().invoke(constantValues),
                    () -> "@PartialEvaluation constructor for %s failed; trying remaining candidates".formatted(canonicalSignature));
            if (instance.isEmpty()) {
                // Constants that make the constructor fail (e.g. an invalid format literal) must only fail when a row is evaluated
                continue;
            }
            Object partialState = specialization.perInstance() ? constantValues : instance.orElseThrow();
            return Optional.of(new PartialEvaluationResult.PartiallyEvaluated(specialization.constantPositions(), partialState, specialization.neverFails()));
        }
        return Optional.empty();
    }

    @Override
    public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention remainingConvention)
    {
        Specialization specialization = specializationsByPositions.get(constantPositions);
        if (specialization == null) {
            throw new TrinoException(
                    FUNCTION_NOT_FOUND,
                    "No partial evaluation specialization for %s with constant positions %s".formatted(canonicalSignature, constantPositions));
        }

        Optional<MethodHandle> instanceFactory = specialization.perInstance() ? Optional.of(specialization.stateInstanceFactory()) : Optional.empty();
        if (instanceFactory.isPresent() && !remainingConvention.supportsInstanceFactory()) {
            throw new TrinoException(
                    FUNCTION_NOT_FOUND,
                    "Per-instance partial evaluation for (%s) requires instance factory support".formatted(specialization.remainingSignature()));
        }

        InvocationConvention adapterTargetConvention = toAdapterTargetConvention(remainingConvention);
        Choice bestChoice = specialization.choices().stream()
                .filter(choice -> ScalarFunctionAdapter.canAdapt(choice.invocationConvention(), adapterTargetConvention))
                .max(comparingInt(Choice::score))
                .orElseThrow(() -> new TrinoException(
                        FUNCTION_NOT_FOUND,
                        "Partially evaluated implementation for (%s) cannot be adapted to convention (%s)".formatted(specialization.remainingSignature(), remainingConvention)));

        return adaptCheckedImplementation(
                specialization.remainingSignature(),
                adapterTargetConvention,
                bestChoice.invocationConvention(),
                bestChoice.methodHandle(),
                instanceFactory,
                bestChoice.lambdaInterfaces());
    }

    static ScalarFunctionImplementation adaptPartiallyEvaluatedImplementation(
            BoundSignature remainingSignature,
            InvocationConvention remainingConvention,
            InvocationConvention actualConvention,
            MethodHandle methodHandle,
            Optional<MethodHandle> instanceFactory,
            List<Class<?>> lambdaInterfaces)
    {
        if (instanceFactory.isPresent() && !remainingConvention.supportsInstanceFactory()) {
            throw new TrinoException(FUNCTION_NOT_FOUND, "Per-instance partial evaluation for (%s) requires instance factory support".formatted(remainingSignature));
        }

        InvocationConvention adapterTargetConvention = toAdapterTargetConvention(remainingConvention);
        if (!ScalarFunctionAdapter.canAdapt(actualConvention, adapterTargetConvention)) {
            throw new TrinoException(
                    FUNCTION_NOT_FOUND,
                    "Partially evaluated implementation for (%s) cannot be adapted to convention (%s)".formatted(remainingSignature, remainingConvention));
        }

        return adaptCheckedImplementation(
                remainingSignature,
                adapterTargetConvention,
                actualConvention,
                methodHandle,
                instanceFactory,
                lambdaInterfaces);
    }

    private static ScalarFunctionImplementation adaptCheckedImplementation(
            BoundSignature remainingSignature,
            InvocationConvention adapterTargetConvention,
            InvocationConvention actualConvention,
            MethodHandle methodHandle,
            Optional<MethodHandle> instanceFactory,
            List<Class<?>> lambdaInterfaces)
    {
        MethodHandle adapted = ScalarFunctionAdapter.adapt(
                methodHandle,
                remainingSignature.getReturnType(),
                remainingSignature.getArgumentTypes(),
                actualConvention,
                adapterTargetConvention);
        return ScalarFunctionImplementation.builder()
                .methodHandle(adapted)
                .instanceFactory(instanceFactory)
                .lambdaInterfaces(lambdaInterfaces)
                .build();
    }

    private static InvocationConvention toAdapterTargetConvention(InvocationConvention remainingConvention)
    {
        // ScalarFunctionAdapter preserves parameter 0 (state or per-instance receiver) when supportsInstanceFactory is true
        return new InvocationConvention(
                remainingConvention.getArgumentConventions(),
                remainingConvention.getReturnConvention(),
                remainingConvention.supportsSession(),
                true);
    }

    private static boolean allConstantsPresent(Set<Integer> constantPositions, List<Optional<Constant>> arguments)
    {
        for (int position : constantPositions) {
            if (arguments.get(position).isEmpty()) {
                return false;
            }
        }
        return true;
    }

    private static Object[] extractConstantValues(List<Integer> positions, List<Optional<Constant>> arguments)
    {
        Object[] values = new Object[positions.size()];
        for (int index = 0; index < positions.size(); index++) {
            values[index] = arguments.get(positions.get(index)).orElseThrow().getValue();
        }
        return values;
    }

    private static boolean nullsAllowed(Object[] values, List<Boolean> nullable)
    {
        for (int index = 0; index < values.length; index++) {
            if (values[index] == null && !nullable.get(index)) {
                return false;
            }
        }
        return true;
    }

    private static Optional<Object> tryInvoke(ThrowingSupplier supplier, Supplier<String> failureMessage)
    {
        try {
            return Optional.ofNullable(supplier.get());
        }
        catch (Error e) {
            throw e;
        }
        catch (TrinoException e) {
            if (e.getErrorCode().equals(FUNCTION_IMPLEMENTATION_ERROR.toErrorCode())) {
                throw e;
            }
            if (log.isDebugEnabled()) {
                log.debug(e, "%s", failureMessage.get());
            }
            return Optional.empty();
        }
        catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
        catch (Throwable t) {
            if (log.isDebugEnabled()) {
                log.debug(t, "%s", failureMessage.get());
            }
            return Optional.empty();
        }
    }

    @FunctionalInterface
    private interface ThrowingSupplier
    {
        Object get()
                throws Throwable;
    }

    private static MethodHandle toStateInstanceFactory(MethodHandle constructor, int constantCount)
    {
        MethodHandle generic = constructor.asType(MethodType.genericMethodType(constantCount).changeReturnType(constructor.type().returnType()));
        return generic.asSpreader(Object[].class, constantCount);
    }

    public record Evaluator(
            String description,
            Set<Integer> constantPositions,
            List<Integer> parameterConstantPositions,
            List<Boolean> parameterNullable,
            MethodHandle methodHandle)
    {
        public Evaluator
        {
            requireNonNull(description, "description is null");
            constantPositions = ImmutableSet.copyOf(requireNonNull(constantPositions, "constantPositions is null"));
            parameterConstantPositions = ImmutableList.copyOf(requireNonNull(parameterConstantPositions, "parameterConstantPositions is null"));
            parameterNullable = ImmutableList.copyOf(requireNonNull(parameterNullable, "parameterNullable is null"));
            requireNonNull(methodHandle, "methodHandle is null");
        }
    }

    public record Specialization(
            Set<Integer> constantPositions,
            boolean perInstance,
            boolean neverFails,
            BoundSignature remainingSignature,
            List<Choice> choices,
            List<Integer> constructorConstantPositions,
            List<Boolean> constructorConstantNullable,
            MethodHandle stateInstanceFactory)
    {
        public static Specialization create(
                Set<Integer> constantPositions,
                boolean perInstance,
                boolean neverFails,
                BoundSignature remainingSignature,
                List<Choice> choices,
                List<Integer> constructorConstantPositions,
                List<Boolean> constructorConstantNullable,
                MethodHandle constructor)
        {
            return new Specialization(
                    constantPositions,
                    perInstance,
                    neverFails,
                    remainingSignature,
                    choices,
                    constructorConstantPositions,
                    constructorConstantNullable,
                    toStateInstanceFactory(constructor, constructorConstantPositions.size()));
        }

        public Specialization
        {
            constantPositions = ImmutableSet.copyOf(requireNonNull(constantPositions, "constantPositions is null"));
            requireNonNull(remainingSignature, "remainingSignature is null");
            choices = ImmutableList.copyOf(requireNonNull(choices, "choices is null"));
            constructorConstantPositions = ImmutableList.copyOf(requireNonNull(constructorConstantPositions, "constructorConstantPositions is null"));
            constructorConstantNullable = ImmutableList.copyOf(requireNonNull(constructorConstantNullable, "constructorConstantNullable is null"));
            requireNonNull(stateInstanceFactory, "stateInstanceFactory is null");
        }
    }

    public record Choice(
            InvocationConvention invocationConvention,
            List<Class<?>> lambdaInterfaces,
            MethodHandle methodHandle,
            int score)
    {
        public Choice(
                InvocationReturnConvention returnConvention,
                List<InvocationArgumentConvention> argumentConventions,
                List<Class<?>> lambdaInterfaces,
                MethodHandle methodHandle)
        {
            this(new InvocationConvention(
                            argumentConventions,
                            returnConvention,
                            methodHandle.type().parameterList().contains(ConnectorSession.class),
                            true),
                    lambdaInterfaces,
                    methodHandle,
                    ScalarImplementationChoice.computeScore(argumentConventions));
        }

        public Choice
        {
            requireNonNull(invocationConvention, "invocationConvention is null");
            lambdaInterfaces = ImmutableList.copyOf(requireNonNull(lambdaInterfaces, "lambdaInterfaces is null"));
            requireNonNull(methodHandle, "methodHandle is null");
        }
    }
}
