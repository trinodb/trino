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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.FUNCTION_NOT_FOUND;
import static io.trino.util.Reflection.methodHandle;
import static java.util.Comparator.comparing;
import static java.util.Comparator.comparingInt;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

public final class PartiallyEvaluatedSqlScalarFunction
        implements SpecializedSqlScalarFunction
{
    private static final Logger log = Logger.get(PartiallyEvaluatedSqlScalarFunction.class);
    private static final MethodHandle CONSTANT_VALUES_ARRAY = methodHandle(ConstantValues.class, "values");
    private static final Comparator<Set<Integer>> CONSTANT_POSITIONS_COMPARATOR =
            comparingInt(Set<Integer>::size).reversed()
                    .thenComparing(positions -> positions.stream().mapToInt(Integer::intValue).sorted().toArray(), Arrays::compare);

    private final SpecializedSqlScalarFunction nonConstantImplementation;
    private final List<Evaluator> partialEvaluators;
    private final List<Specialization> specializations;
    private final Map<Set<Integer>, Specialization> specializationsByPositions;

    public PartiallyEvaluatedSqlScalarFunction(
            SpecializedSqlScalarFunction nonConstantImplementation,
            List<Evaluator> partialEvaluators,
            List<Specialization> specializations)
    {
        this.nonConstantImplementation = requireNonNull(nonConstantImplementation, "nonConstantImplementation is null");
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
        return nonConstantImplementation.getScalarFunctionImplementation(invocationConvention);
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
                    "@PartialEvaluator method failed; trying remaining candidates");
            if (evaluated.isEmpty()) {
                continue;
            }
            @SuppressWarnings("unchecked")
            Optional<PartialEvaluationResult> result = (Optional<PartialEvaluationResult>) evaluated.orElseThrow();
            if (result.isPresent()) {
                if (result.orElseThrow() instanceof PartialEvaluationResult.PartiallyEvaluated) {
                    throw new TrinoException(
                            FUNCTION_IMPLEMENTATION_ERROR,
                            "@PartialEvaluator method must return Identity, not PartiallyEvaluated");
                }
                return result;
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
            ConstantValues state = new ConstantValues(constantValues);
            Optional<Object> instance = tryInvoke(
                    () -> specialization.stateInstanceFactory().invoke(state),
                    "@PartialEvaluation constructor failed for %s; trying remaining candidates".formatted(specialization.boundSignature()));
            if (instance.isEmpty()) {
                // Constants that make the constructor fail (e.g. an invalid format literal) must only fail when a row is evaluated
                continue;
            }
            Object partialState = specialization.perInstance() ? state : instance.orElseThrow();
            return Optional.of(new PartialEvaluationResult.PartiallyEvaluated(specialization.constantPositions(), partialState, specialization.neverFails()));
        }
        return Optional.empty();
    }

    @Override
    public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention remainingConvention)
    {
        Specialization specialization = specializationsByPositions.get(constantPositions);
        if (specialization == null) {
            throw new TrinoException(FUNCTION_NOT_FOUND, "No partial evaluation specialization for constant positions %s".formatted(constantPositions));
        }

        InvocationConvention adapterTargetConvention = toAdapterTargetConvention(remainingConvention);
        Choice bestChoice = specialization.choices().stream()
                .filter(choice -> ScalarFunctionAdapter.canAdapt(choice.invocationConvention(), adapterTargetConvention))
                .max(comparingInt(Choice::score))
                .orElseThrow(() -> new TrinoException(
                        FUNCTION_NOT_FOUND,
                        "Partially evaluated implementation for (%s) cannot be adapted to convention (%s)".formatted(specialization.boundSignature(), remainingConvention)));

        return adaptPartiallyEvaluatedImplementation(
                specialization.boundSignature(),
                remainingConvention,
                bestChoice.invocationConvention(),
                bestChoice.methodHandle(),
                specialization.perInstance() ? Optional.of(specialization.stateInstanceFactory()) : Optional.empty(),
                bestChoice.lambdaInterfaces());
    }

    static ScalarFunctionImplementation adaptPartiallyEvaluatedImplementation(
            BoundSignature remainingBoundSignature,
            InvocationConvention remainingConvention,
            InvocationConvention actualConvention,
            MethodHandle methodHandle,
            Optional<MethodHandle> instanceFactory,
            List<Class<?>> lambdaInterfaces)
    {
        if (instanceFactory.isPresent() && !remainingConvention.supportsInstanceFactory()) {
            throw new TrinoException(FUNCTION_NOT_FOUND, "Per-instance partial evaluation for (%s) requires instance factory support".formatted(remainingBoundSignature));
        }

        InvocationConvention adapterTargetConvention = toAdapterTargetConvention(remainingConvention);
        if (!ScalarFunctionAdapter.canAdapt(actualConvention, adapterTargetConvention)) {
            throw new TrinoException(
                    FUNCTION_NOT_FOUND,
                    "Partially evaluated implementation for (%s) cannot be adapted to convention (%s)".formatted(remainingBoundSignature, remainingConvention));
        }

        MethodHandle adapted = ScalarFunctionAdapter.adapt(
                methodHandle,
                remainingBoundSignature.getReturnType(),
                remainingBoundSignature.getArgumentTypes(),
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

    private static Optional<Object> tryInvoke(ThrowingSupplier supplier, String failureMessage)
    {
        try {
            return Optional.ofNullable(supplier.get());
        }
        catch (Error e) {
            throw e;
        }
        catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
        catch (Throwable t) {
            log.debug(t, "%s", failureMessage);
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
        MethodHandle spread = generic.asSpreader(Object[].class, constantCount);
        return MethodHandles.filterArguments(spread, 0, CONSTANT_VALUES_ARRAY);
    }

    public record ConstantValues(Object[] values)
    {
        public ConstantValues
        {
            requireNonNull(values, "values is null");
        }
    }

    public record Evaluator(
            Set<Integer> constantPositions,
            List<Integer> parameterConstantPositions,
            List<Boolean> parameterNullable,
            MethodHandle methodHandle)
    {
        public Evaluator
        {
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
            BoundSignature boundSignature,
            List<Choice> choices,
            List<Integer> constructorConstantPositions,
            List<Boolean> constructorConstantNullable,
            MethodHandle stateInstanceFactory)
    {
        public Specialization(
                Set<Integer> constantPositions,
                boolean perInstance,
                boolean neverFails,
                BoundSignature boundSignature,
                List<Choice> choices,
                List<Integer> constructorConstantPositions,
                List<Boolean> constructorConstantNullable)
        {
            this(constantPositions,
                    perInstance,
                    neverFails,
                    boundSignature,
                    choices,
                    constructorConstantPositions,
                    constructorConstantNullable,
                    toStateInstanceFactory(choices.getFirst().instanceFactory(), constructorConstantPositions.size()));
        }

        public Specialization
        {
            constantPositions = ImmutableSet.copyOf(requireNonNull(constantPositions, "constantPositions is null"));
            requireNonNull(boundSignature, "boundSignature is null");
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
            MethodHandle instanceFactory,
            int score)
    {
        public Choice(
                InvocationReturnConvention returnConvention,
                List<InvocationArgumentConvention> argumentConventions,
                List<Class<?>> lambdaInterfaces,
                MethodHandle methodHandle,
                MethodHandle instanceFactory)
        {
            this(new InvocationConvention(
                            argumentConventions,
                            returnConvention,
                            methodHandle.type().parameterList().contains(ConnectorSession.class),
                            true),
                    lambdaInterfaces,
                    methodHandle,
                    instanceFactory,
                    ScalarImplementationChoice.computeScore(argumentConventions));
        }

        public Choice
        {
            requireNonNull(invocationConvention, "invocationConvention is null");
            lambdaInterfaces = ImmutableList.copyOf(requireNonNull(lambdaInterfaces, "lambdaInterfaces is null"));
            requireNonNull(methodHandle, "methodHandle is null");
            requireNonNull(instanceFactory, "instanceFactory is null");
        }
    }
}
