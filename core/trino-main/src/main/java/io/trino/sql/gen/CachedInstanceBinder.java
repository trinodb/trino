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

import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.expression.BytecodeExpression;

import java.lang.invoke.MethodHandle;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.newArray;
import static io.trino.sql.gen.BytecodeUtils.invoke;
import static io.trino.sql.gen.BytecodeUtils.loadConstant;
import static java.util.Objects.requireNonNull;

public final class CachedInstanceBinder
{
    private final ClassDefinition classDefinition;
    private final CallSiteBinder callSiteBinder;
    private final Map<FieldDefinition, Initializer> initializers = new LinkedHashMap<>();
    private int nextId;

    public CachedInstanceBinder(ClassDefinition classDefinition, CallSiteBinder callSiteBinder)
    {
        this.classDefinition = requireNonNull(classDefinition, "classDefinition is null");
        this.callSiteBinder = requireNonNull(callSiteBinder, "callSiteBinder is null");
    }

    public CallSiteBinder getCallSiteBinder()
    {
        return callSiteBinder;
    }

    public boolean hasCachedInstances()
    {
        return !initializers.isEmpty();
    }

    public FieldDefinition getCachedInstance(MethodHandle methodHandle, Optional<Binding> stateBinding)
    {
        FieldDefinition field = classDefinition.declareField(a(PRIVATE, FINAL), "__cachedInstance" + nextId, callSiteBinder.getAccessibleType(methodHandle.type().returnType()));
        initializers.put(field, new Initializer(methodHandle, requireNonNull(stateBinding, "stateBinding is null")));
        nextId++;
        return field;
    }

    public void generateInitializations(Variable thisVariable, BytecodeBlock block)
    {
        for (Entry<FieldDefinition, Initializer> entry : initializers.entrySet()) {
            block.append(thisVariable)
                    .append(createInitializationExpression(entry.getValue()))
                    .putField(entry.getKey());
        }
    }

    public void generateCreateCachedInstances(Scope scope, BytecodeBlock body)
    {
        if (initializers.isEmpty()) {
            body.pushNull().retObject();
            return;
        }
        Variable instances = scope.declareVariable("instances", body, newArray(type(Object[].class), initializers.size()));
        int index = 0;
        for (Initializer initializer : initializers.values()) {
            body.append(instances.setElement(index, createInitializationExpression(initializer).cast(Object.class)));
            index++;
        }
        body.append(instances).retObject();
    }

    public void generateInitializationsFromArray(Variable thisVariable, Variable cachedInstances, BytecodeBlock block)
    {
        int index = 0;
        for (FieldDefinition field : initializers.keySet()) {
            block.append(thisVariable.setField(field, cachedInstances.getElement(index).cast(field.getType())));
            index++;
        }
    }

    private BytecodeExpression createInitializationExpression(Initializer initializer)
    {
        Binding binding = callSiteBinder.bind(initializer.factory());
        return initializer.stateBinding()
                .map(stateBinding -> invoke(binding, "instanceFieldConstructor", loadConstant(stateBinding)))
                .orElseGet(() -> invoke(binding, "instanceFieldConstructor"));
    }

    private record Initializer(MethodHandle factory, Optional<Binding> stateBinding) {}
}
