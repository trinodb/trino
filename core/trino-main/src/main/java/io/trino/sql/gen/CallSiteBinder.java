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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.expression.Constant;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Objects.requireNonNull;

/**
 * Binds method handles and constants used by a generated class. The bindings are attached
 * to the hidden class as class data: constants load as dynamic constants and method handles
 * are invoked exactly through a dynamic constant load.
 */
public final class CallSiteBinder
{
    private final ClassLoader classLoader = CallSiteBinder.class.getClassLoader();
    private final List<Object> bindings = new ArrayList<>();
    // Method handle and plain constant bindings deduplicate by identity so repeated types
    // and cached operator handles share a single constant pool entry and resolution.
    // Derived bindings always allocate a dedicated slot so each template call site recomputes
    // its value from its own source constants.
    private final Map<MethodHandle, Binding> methodHandleBindings = new IdentityHashMap<>();
    private final Map<ConstantKey, Binding> constantBindings = new HashMap<>();
    private final Map<Integer, DerivedBinding> derivedBindings = new HashMap<>();
    private boolean valueDependent;

    public Binding bind(MethodHandle method)
    {
        return methodHandleBindings.computeIfAbsent(method, handle -> {
            // Bound handles can come from plugin class loaders. Hide reference
            // types the generated-code loader cannot resolve to the same class.
            MethodType type = getAccessibleType(handle.type());
            if (!handle.type().equals(type)) {
                handle = handle.asType(type);
            }

            return addBinding(handle, type, Binding.Kind.HANDLE);
        });
    }

    public Binding bind(Object constant, Class<?> type)
    {
        // stored raw so it can be loaded as a dynamic constant from the class data
        return constantBindings.computeIfAbsent(
                new ConstantKey(constant, type),
                _ -> addBinding(constant, methodType(getAccessibleType(type)), Binding.Kind.CONSTANT));
    }

    /**
     * Binds a value derived from the given bound {@link Constant} instances so that
     * {@link ClassTemplateCache} can reuse the compiled bytecode template across different
     * literals.
     *
     * @param sourceConstants the bound constant instances from which the value was derived
     * @param type the JVM type of the bound constant slot
     * @param recomputeValue computes the derived value for a new set of constants on a template hit;
     *         returning {@link Optional#empty()} aborts template reuse and triggers recompilation
     * @param initialValue the already-computed derived value used for the current compilation
     */
    public Binding bindDerived(
            List<Constant> sourceConstants,
            Class<?> type,
            Function<List<Constant>, Optional<Object>> recomputeValue,
            Object initialValue)
    {
        requireNonNull(sourceConstants, "sourceConstants is null");
        requireNonNull(type, "type is null");
        requireNonNull(recomputeValue, "recomputeValue is null");
        requireNonNull(initialValue, "initialValue is null");
        int slot = bindings.size();
        Binding binding = addBinding(initialValue, methodType(getAccessibleType(type)), Binding.Kind.CONSTANT);
        derivedBindings.put(slot, new DerivedBinding(ImmutableList.copyOf(sourceConstants), recomputeValue));
        return binding;
    }

    Map<Integer, DerivedBinding> getDerivedBindings()
    {
        return ImmutableMap.copyOf(derivedBindings);
    }

    record DerivedBinding(List<Constant> sourceConstants, Function<List<Constant>, Optional<Object>> recomputeValue) {}

    private Binding addBinding(Object value, MethodType type, Binding.Kind kind)
    {
        Binding binding = new Binding(bindings.size(), type, kind);
        bindings.add(value);
        return binding;
    }

    /**
     * Marks the generated bytecode as dependent on constant values, e.g. switch labels
     * derived from literals, so it cannot serve as a template for other constants.
     */
    public void markValueDependent()
    {
        valueDependent = true;
    }

    public boolean isValueDependent()
    {
        return valueDependent;
    }

    public List<Object> getClassData()
    {
        return ImmutableList.copyOf(bindings);
    }

    public MethodType getAccessibleType(MethodType type)
    {
        MethodType accessibleType = type.changeReturnType(getAccessibleType(type.returnType()));
        for (int i = 0; i < type.parameterCount(); i++) {
            accessibleType = accessibleType.changeParameterType(i, getAccessibleType(type.parameterType(i)));
        }
        return accessibleType;
    }

    public Class<?> getAccessibleType(Class<?> type)
    {
        if (isAccessible(type)) {
            return type;
        }
        return Object.class;
    }

    private boolean isAccessible(Class<?> type)
    {
        if (type.isPrimitive()) {
            return true;
        }
        try {
            return Class.forName(type.getName(), false, classLoader) == type;
        }
        catch (ClassNotFoundException | LinkageError _) {
            return false;
        }
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("bindings", bindings)
                .toString();
    }

    private record ConstantKey(Object constant, Class<?> type)
    {
        @Override
        public boolean equals(Object other)
        {
            return other instanceof ConstantKey that && constant == that.constant && type == that.type;
        }

        @Override
        public int hashCode()
        {
            return System.identityHashCode(constant) * 31 + type.hashCode();
        }
    }
}
