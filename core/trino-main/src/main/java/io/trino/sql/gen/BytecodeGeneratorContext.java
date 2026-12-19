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
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.instruction.LabelNode;
import io.airlift.slice.Slice;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.sql.gen.ExpressionBytecodeCompiler.LetBinding;
import io.trino.sql.ir.Expression;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.gen.BytecodeUtils.generateFullInvocation;
import static io.trino.sql.gen.BytecodeUtils.generateInvocation;
import static io.trino.sql.gen.BytecodeUtils.ifWasNullPopAndGoto;
import static io.trino.sql.gen.BytecodeUtils.loadBindingHandle;
import static java.util.Objects.requireNonNull;

public class BytecodeGeneratorContext
{
    private final ExpressionBytecodeCompiler expressionCompiler;
    private final Scope scope;
    private final CallSiteBinder callSiteBinder;
    private final CachedInstanceBinder cachedInstanceBinder;
    private final FunctionManager functionManager;
    private final Metadata metadata;
    private final Variable wasNull;
    private final ClassDefinition classDefinition;
    private final List<Parameter> contextArguments;  // arguments that need to be propagated to generated methods to be able to resolve underlying references, session, etc.
    private final Map<String, LetBinding> lets;

    public BytecodeGeneratorContext(
            ExpressionBytecodeCompiler expressionCompiler,
            Scope scope,
            CallSiteBinder callSiteBinder,
            CachedInstanceBinder cachedInstanceBinder,
            FunctionManager functionManager,
            Metadata metadata,
            ClassDefinition classDefinition,
            List<Parameter> contextArguments)
    {
        this(expressionCompiler, scope, callSiteBinder, cachedInstanceBinder, functionManager, metadata, classDefinition, contextArguments, Map.of());
    }

    public BytecodeGeneratorContext(
            ExpressionBytecodeCompiler expressionCompiler,
            Scope scope,
            CallSiteBinder callSiteBinder,
            CachedInstanceBinder cachedInstanceBinder,
            FunctionManager functionManager,
            Metadata metadata,
            ClassDefinition classDefinition,
            List<Parameter> contextArguments,
            Map<String, LetBinding> lets)
    {
        requireNonNull(expressionCompiler, "expressionCompiler is null");
        requireNonNull(cachedInstanceBinder, "cachedInstanceBinder is null");
        requireNonNull(scope, "scope is null");
        requireNonNull(callSiteBinder, "callSiteBinder is null");
        requireNonNull(functionManager, "functionManager is null");
        requireNonNull(metadata, "metadata is null");
        requireNonNull(classDefinition, "classDefinition is null");

        this.expressionCompiler = expressionCompiler;
        this.scope = scope;
        this.callSiteBinder = callSiteBinder;
        this.cachedInstanceBinder = cachedInstanceBinder;
        this.functionManager = functionManager;
        this.metadata = metadata;
        this.wasNull = scope.getVariable("wasNull");
        this.classDefinition = classDefinition;
        this.contextArguments = ImmutableList.copyOf(contextArguments);
        this.lets = ImmutableMap.copyOf(lets);
    }

    public Scope getScope()
    {
        return scope;
    }

    public CallSiteBinder getCallSiteBinder()
    {
        return callSiteBinder;
    }

    public BytecodeNode generate(Expression expression)
    {
        return expressionCompiler.compile(expression, scope, Optional.empty(), lets);
    }

    public Map<String, LetBinding> lets()
    {
        return lets;
    }

    public ScalarFunctionImplementation getScalarFunctionImplementation(ResolvedFunction resolvedFunction, InvocationConvention invocationConvention)
    {
        return functionManager.getScalarFunctionImplementation(resolvedFunction, invocationConvention);
    }

    /**
     * Generates a function call with null handling, automatic binding of session parameter, etc.
     */
    public BytecodeNode generateCall(ResolvedFunction resolvedFunction, List<BytecodeNode> arguments)
    {
        return generateInvocation(scope, resolvedFunction, functionManager, arguments, callSiteBinder);
    }

    public BytecodeNode generateFullCall(ResolvedFunction resolvedFunction, List<Expression> arguments)
    {
        Optional<Binding> pattern = RegulatorExpressionCompiler.bindPattern(callSiteBinder, resolvedFunction, arguments);
        if (pattern.isPresent()) {
            Binding binding = pattern.orElseThrow();
            Class<?> returnType = binding.getType().returnType();
            LabelNode end = new LabelNode("end");
            return new BytecodeBlock()
                    .append(loadBindingHandle(binding))
                    .append(generate(arguments.getFirst()))
                    .append(ifWasNullPopAndGoto(scope, end, returnType, Slice.class, MethodHandle.class))
                    .invokeVirtual(MethodHandle.class, "invokeExact", returnType, Slice.class)
                    .visitLabel(end);
        }

        List<Function<Optional<Class<?>>, BytecodeNode>> argumentCompilers = arguments.stream()
                .map(this::argumentCompiler)
                .collect(toImmutableList());

        Function<MethodHandle, BytecodeNode> instance = instanceFactory -> scope.getThis().getField(cachedInstanceBinder.getCachedInstance(instanceFactory));

        return generateFullInvocation(scope, resolvedFunction, functionManager, instance, argumentCompilers, callSiteBinder);
    }

    private Function<Optional<Class<?>>, BytecodeNode> argumentCompiler(Expression argument)
    {
        return lambdaInterface -> expressionCompiler.compile(argument, scope, lambdaInterface, lets);
    }

    public Variable wasNull()
    {
        return wasNull;
    }

    public ClassDefinition getClassDefinition()
    {
        return classDefinition;
    }

    public ExpressionBytecodeCompiler getExpressionCompiler()
    {
        return expressionCompiler;
    }

    public CachedInstanceBinder getCachedInstanceBinder()
    {
        return cachedInstanceBinder;
    }

    public FunctionManager getFunctionManager()
    {
        return functionManager;
    }

    public Metadata getMetadata()
    {
        return metadata;
    }

    public List<Parameter> getContextArguments()
    {
        return contextArguments;
    }
}
