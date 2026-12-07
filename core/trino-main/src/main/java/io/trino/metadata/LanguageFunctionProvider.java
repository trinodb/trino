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

import io.trino.execution.TaskId;
import io.trino.spi.QueryId;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.sql.routine.ir.IrRoutine;
import io.trino.type.CharVarcharCoercion;

import java.lang.invoke.MethodHandle;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public interface LanguageFunctionProvider
{
    LanguageFunctionProvider DISABLED = new LanguageFunctionProvider()
    {
        @Override
        public ScalarFunctionImplementation specialize(FunctionId functionId, InvocationConvention invocationConvention, FunctionManager functionManager)
        {
            throw new UnsupportedOperationException("SQL language functions are disabled");
        }

        @Override
        public void registerTask(TaskId taskId, Map<FunctionId, LanguageFunctionData> languageFunctions)
        {
            if (!languageFunctions.isEmpty()) {
                throw new UnsupportedOperationException("SQL language functions are disabled");
            }
        }

        @Override
        public void unregisterTask(TaskId taskId) {}
    };

    ScalarFunctionImplementation specialize(FunctionId functionId, InvocationConvention invocationConvention, FunctionManager functionManager);

    void registerTask(TaskId taskId, Map<FunctionId, LanguageFunctionData> languageFunctions);

    void unregisterTask(TaskId taskId);

    /**
     * Polls an idle instance of a function for an interpreted call in the given query. Creating an instance
     * can be expensive, for example starting a language runtime, so a provider may keep idle instances for
     * reuse by later calls within the same query.
     * <p>
     * Ownership of an instance (whether polled from this method or newly created by the caller):
     * <ul>
     *   <li>If a call is skipped (for example, due to a {@code NULL} argument to a non-nullable parameter),
     *       no instance should be acquired.</li>
     *   <li>After a successful call, or a call that fails with a {@code USER_ERROR}
     *       {@link io.trino.spi.TrinoException}, offer the instance to {@link #offerIdleInstance}.</li>
     *   <li>After any other failure, do not offer the instance; the caller must close it if it implements
     *       {@link AutoCloseable}, because its state is unknown.</li>
     * </ul>
     */
    default Optional<Object> pollIdleInstance(QueryId queryId, FunctionId functionId, MethodHandle instanceFactory)
    {
        return Optional.empty();
    }

    /**
     * Offers an instance of a function for reuse by later interpreted calls in the same query.
     * If this method returns {@code true}, the provider takes ownership of the instance and is responsible
     * for reusing or closing it if it implements {@link AutoCloseable}. If it returns {@code false}, the
     * caller retains ownership and must close the instance if it implements {@link AutoCloseable}.
     */
    default boolean offerIdleInstance(QueryId queryId, FunctionId functionId, MethodHandle instanceFactory, Object instance)
    {
        return false;
    }

    record LanguageFunctionData(Optional<IrRoutine> irRoutine, Optional<LanguageFunctionDefinition> definition, CharVarcharCoercion charVarcharCoercion)
    {
        public LanguageFunctionData
        {
            requireNonNull(irRoutine, "irRoutine is null");
            requireNonNull(definition, "definition is null");
            checkArgument(irRoutine.isPresent() != definition.isPresent(), "exactly one of irRoutine and metadata must be present");
            requireNonNull(charVarcharCoercion, "charVarcharCoercion is null");
        }

        public static LanguageFunctionData ofIrRoutine(IrRoutine irRoutine, CharVarcharCoercion charVarcharCoercion)
        {
            return new LanguageFunctionData(Optional.of(irRoutine), Optional.empty(), charVarcharCoercion);
        }

        public static LanguageFunctionData ofDefinition(LanguageFunctionDefinition metadata, CharVarcharCoercion charVarcharCoercion)
        {
            return new LanguageFunctionData(Optional.empty(), Optional.of(metadata), charVarcharCoercion);
        }
    }
}
