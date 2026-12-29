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

import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.Variable;
import io.trino.FullConnectorSession;
import io.trino.connector.CatalogHandle;
import io.trino.spi.connector.ConnectorSession;

import java.lang.invoke.MethodHandle;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.CodeBlock.block;
import static io.trino.util.CompilerUtils.accessibleType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.util.Objects.requireNonNull;

public final class CachedInstanceBinder
{
    private final ClassDefinition definition;
    private final Map<FieldDefinition, MethodHandle> initializers = new LinkedHashMap<>();
    private final Map<LambdaCacheKey, LambdaCacheFields> lambdaCaches = new LinkedHashMap<>();
    private final Map<CatalogHandle, FieldDefinition> connectorSessionFields = new LinkedHashMap<>();
    private int nextId;
    private boolean frozen;

    public CachedInstanceBinder(ClassDefinition definition)
    {
        this.definition = requireNonNull(definition, "definition is null");
    }

    FieldDefinition getCachedInstance(MethodHandle factory)
    {
        requireNonNull(factory, "factory is null");
        checkState(!frozen, "Cached instance requested after constructor initialization was generated");
        Class<?> fieldType = accessibleType(factory.type().returnType());
        FieldDefinition field = definition.field("__cachedInstance" + nextId, fieldType).access(PRIVATE, FINAL).build();
        initializers.put(field, factory);
        nextId++;
        return field;
    }

    LambdaCacheFields captureFreeLambdaFields(String methodName, Class<?> lambdaInterface)
    {
        requireNonNull(methodName, "methodName is null");
        requireNonNull(lambdaInterface, "lambdaInterface is null");
        checkState(!frozen, "Lambda cache requested after constructor initialization was generated");
        return lambdaCaches.computeIfAbsent(new LambdaCacheKey(methodName, lambdaInterface), _ -> {
            int id = lambdaCaches.size();
            FieldDefinition instanceField = definition.field("lambda_" + id + "_instance", lambdaInterface).access(PRIVATE).build();
            FieldDefinition sessionField = definition.field("lambda_" + id + "_session", ConnectorSession.class).access(PRIVATE).build();
            return new LambdaCacheFields(instanceField, sessionField);
        });
    }

    /**
     * Returns an expression that loads the session bound to {@code catalogHandle} from a field. It is bound on first use,
     * because the session is not available to every generated constructor, and again when a call passes another session.
     */
    public BytecodeExpression loadConnectorSession(Variable thisVariable, BytecodeExpression session, CatalogHandle catalogHandle, CodeBlock.Builder body, String name)
    {
        checkState(!frozen, "Connector session requested after constructor initialization was generated");
        FieldDefinition field = connectorSessionFields.computeIfAbsent(
                catalogHandle,
                _ -> definition.field("__connectorSession" + connectorSessionFields.size(), BoundConnectorSession.class).access(PRIVATE).build());

        Variable bound = body.declare(name, thisVariable.getField(field));
        body.append(IfStatement.builder()
                .condition(bound.isNull().or(bound.invoke("session", ConnectorSession.class).notEqual(session)))
                .then(block(
                        bound.set(newInstance(BoundConnectorSession.class, session, bindConnectorSession(catalogHandle, session))),
                        thisVariable.setField(field, bound)))
                .build());
        return bound.invoke("boundSession", ConnectorSession.class);
    }

    /**
     * Returns an expression that rebinds {@code session} to {@code catalogHandle}.
     */
    private static BytecodeExpression bindConnectorSession(CatalogHandle catalogHandle, BytecodeExpression session)
    {
        return invokeStatic(FullConnectorSession.class, "toConnectorSession", ConnectorSession.class, session, boundConstant(catalogHandle, CatalogHandle.class));
    }

    public void generateInitializations(Variable thisVariable, CodeBlock.Builder body)
    {
        requireNonNull(thisVariable, "thisVariable is null");
        requireNonNull(body, "body is null");
        checkState(!frozen, "Cached instance initializations already generated");
        initializers.forEach((field, factory) -> body.append(thisVariable.setField(field, boundMethodHandle(factory).invoke())));
        frozen = true;
    }

    private record LambdaCacheKey(String methodName, Class<?> lambdaInterface) {}

    record LambdaCacheFields(FieldDefinition instanceField, FieldDefinition sessionField) {}

    // The field holds the session with the session bound from it, so one read of the field sees a matching pair
    public record BoundConnectorSession(ConnectorSession session, ConnectorSession boundSession)
    {
        public BoundConnectorSession
        {
            requireNonNull(session, "session is null");
            requireNonNull(boundSession, "boundSession is null");
        }
    }
}
