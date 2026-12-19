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
package io.trino.sql;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Type;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static java.lang.invoke.MethodHandleProxies.asInterfaceInstance;
import static java.util.Objects.requireNonNull;

public class InterpretedFunctionInvoker
{
    private final FunctionManager functionManager;

    public InterpretedFunctionInvoker(FunctionManager functionManager)
    {
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
    }

    public record PreparedInvocation(ScalarFunctionImplementation implementation, Optional<Object> receiver)
    {
        public PreparedInvocation
        {
            requireNonNull(implementation, "implementation is null");
            requireNonNull(receiver, "receiver is null");
        }
    }

    public PreparedInvocation prepare(ResolvedFunction function)
    {
        ScalarFunctionImplementation implementation = functionManager.getScalarFunctionImplementation(
                function,
                getInvocationConvention(function.signature(), function.functionNullability()));
        Optional<Object> receiver = resolveReceiver(function, implementation);
        return new PreparedInvocation(implementation, receiver);
    }

    public Object invoke(ResolvedFunction function, ConnectorSession session, Object... arguments)
    {
        return invoke(function, session, Arrays.asList(arguments));
    }

    /**
     * Arguments must be the native container type for the corresponding SQL types.
     * <p>
     * Returns a value in the native container type corresponding to the declared SQL return type
     */
    public Object invoke(ResolvedFunction function, ConnectorSession session, List<Object> arguments)
    {
        return invoke(function, session, arguments, prepare(function));
    }

    public Object invoke(ResolvedFunction function, ConnectorSession session, List<Object> arguments, PreparedInvocation prepared)
    {
        ScalarFunctionImplementation implementation = prepared.implementation();
        MethodHandle method = implementation.getMethodHandle();

        List<Object> actualArguments = new ArrayList<>();
        prepared.receiver().ifPresent(actualArguments::add);

        // add session
        if (method.type().parameterCount() > actualArguments.size() && method.type().parameterType(actualArguments.size()) == ConnectorSession.class) {
            actualArguments.add(session);
        }

        int lambdaArgumentIndex = 0;
        for (int i = 0; i < arguments.size(); i++) {
            Object argument = arguments.get(i);

            // if argument is null and function does not handle nulls, result is null
            if (argument == null && !function.functionNullability().isArgumentNullable(i)) {
                return null;
            }

            if (function.signature().getArgumentTypes().get(i) instanceof FunctionType) {
                argument = asInterfaceInstance(implementation.getLambdaInterfaces().get(lambdaArgumentIndex), (MethodHandle) argument);
                lambdaArgumentIndex++;
            }

            actualArguments.add(argument);
        }

        try {
            return method.invokeWithArguments(actualArguments);
        }
        catch (Throwable throwable) {
            throw propagate(throwable);
        }
    }

    private Optional<Object> resolveReceiver(ResolvedFunction function, ScalarFunctionImplementation implementation)
    {
        if (function.partialApplication().isPresent()) {
            Object state = functionManager.computePartialEvaluationState(function)
                    .orElseThrow(() -> new TrinoException(
                            FUNCTION_IMPLEMENTATION_ERROR,
                            "Partial evaluation of %s did not return state for bound arguments %s".formatted(
                                    function.partialApplication().orElseThrow().originalSignature(),
                                    function.partialApplication().orElseThrow().boundArguments().keySet())));
            if (implementation.getInstanceFactory().isPresent()) {
                try {
                    return Optional.of(implementation.getInstanceFactory().orElseThrow().invoke(state));
                }
                catch (Throwable throwable) {
                    throw propagate(throwable);
                }
            }
            return Optional.of(state);
        }
        if (implementation.getInstanceFactory().isPresent()) {
            try {
                return Optional.of(implementation.getInstanceFactory().orElseThrow().invoke());
            }
            catch (Throwable throwable) {
                throw propagate(throwable);
            }
        }
        return Optional.empty();
    }

    private static InvocationConvention getInvocationConvention(BoundSignature signature, FunctionNullability functionNullability)
    {
        ImmutableList.Builder<InvocationArgumentConvention> argumentConventions = ImmutableList.builder();
        for (int i = 0; i < signature.getArgumentTypes().size(); i++) {
            Type type = signature.getArgumentTypes().get(i);
            if (type instanceof FunctionType) {
                argumentConventions.add(FUNCTION);
            }
            else if (functionNullability.isArgumentNullable(i)) {
                argumentConventions.add(BOXED_NULLABLE);
            }
            else {
                argumentConventions.add(NEVER_NULL);
            }
        }

        return new InvocationConvention(
                argumentConventions.build(),
                functionNullability.isReturnNullable() ? NULLABLE_RETURN : FAIL_ON_NULL,
                true,
                true);
    }

    private static RuntimeException propagate(Throwable throwable)
    {
        if (throwable instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        throwIfUnchecked(throwable);
        throw new RuntimeException(throwable);
    }
}
