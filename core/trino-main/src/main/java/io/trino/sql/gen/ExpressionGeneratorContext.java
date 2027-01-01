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

import com.google.common.collect.ImmutableMap;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.Variable;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.sql.gen.CachedInstanceBinder.LambdaCacheFields;
import io.trino.sql.gen.ExpressionBytecodeCompiler.CallTarget;
import io.trino.sql.gen.ExpressionBytecodeCompiler.LetBinding;
import io.trino.sql.gen.FunctionInvocationGenerator.ShortCircuitGuard;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

final class ExpressionGeneratorContext
{
    private final ExpressionBytecodeCompiler expressionCompiler;
    private final CachedInstanceBinder cachedInstanceBinder;
    private final FunctionManager functionManager;
    private final Variable thisVariable;
    private final BytecodeExpression session;
    private final CodeBlock.Builder block;
    private final Variable wasNull;
    private final ClassDefinition classDefinition;
    private final Map<String, LetBinding> lets;
    private final int treeNestingDepth;
    @Nullable
    private final ShortCircuitGuard shortCircuitGuard;

    ExpressionGeneratorContext(
            ExpressionBytecodeCompiler expressionCompiler,
            CachedInstanceBinder cachedInstanceBinder,
            FunctionManager functionManager,
            Variable thisVariable,
            BytecodeExpression session,
            CodeBlock.Builder block,
            Variable wasNull,
            ClassDefinition classDefinition,
            Map<String, LetBinding> lets,
            int treeNestingDepth,
            @Nullable ShortCircuitGuard shortCircuitGuard)
    {
        this.expressionCompiler = requireNonNull(expressionCompiler, "expressionCompiler is null");
        this.cachedInstanceBinder = requireNonNull(cachedInstanceBinder, "cachedInstanceBinder is null");
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
        this.thisVariable = requireNonNull(thisVariable, "thisVariable is null");
        this.session = requireNonNull(session, "session is null");
        this.block = requireNonNull(block, "block is null");
        this.wasNull = requireNonNull(wasNull, "wasNull is null");
        this.classDefinition = requireNonNull(classDefinition, "classDefinition is null");
        this.lets = ImmutableMap.copyOf(requireNonNull(lets, "lets is null"));
        this.treeNestingDepth = treeNestingDepth;
        this.shortCircuitGuard = shortCircuitGuard;
    }

    ExpressionGeneratorContext withBlock(CodeBlock.Builder newBlock)
    {
        return withBlockAndGuard(newBlock, null);
    }

    ExpressionGeneratorContext withBlockAndGuard(CodeBlock.Builder newBlock, @Nullable ShortCircuitGuard newShortCircuitGuard)
    {
        return new ExpressionGeneratorContext(
                expressionCompiler,
                cachedInstanceBinder,
                functionManager,
                thisVariable,
                session,
                newBlock,
                wasNull,
                classDefinition,
                lets,
                treeNestingDepth,
                newShortCircuitGuard);
    }

    ExpressionGeneratorContext withAddedTreeNestingDepth(int addedDepth)
    {
        return new ExpressionGeneratorContext(
                expressionCompiler,
                cachedInstanceBinder,
                functionManager,
                thisVariable,
                session,
                block,
                wasNull,
                classDefinition,
                lets,
                treeNestingDepth + addedDepth,
                shortCircuitGuard);
    }

    @Nullable
    CallTarget tryCallTarget(Expression expression)
    {
        return expressionCompiler.tryCallTarget(expression);
    }

    @Nullable
    ClassTemplateCache.Bindings templateBindings()
    {
        return expressionCompiler.templateBindings();
    }

    boolean methodHasRawJumps()
    {
        return expressionCompiler.methodHasRawJumps();
    }

    String uniqueName(String prefix)
    {
        return expressionCompiler.uniqueName(prefix);
    }

    void recordExpressionComplexity(int units)
    {
        expressionCompiler.recordExpressionComplexity(units);
    }

    BytecodeExpression generate(Expression expression)
    {
        return expressionCompiler.compileInto(expression, block, wasNull, Optional.empty(), lets, treeNestingDepth);
    }

    BytecodeExpression compile(Expression expression, CodeBlock.Builder targetBlock, Optional<Class<?>> lambdaInterface)
    {
        return expressionCompiler.compileInto(expression, targetBlock, wasNull, lambdaInterface, lets, treeNestingDepth);
    }

    BytecodeExpression compileWithWasNull(Expression expression, CodeBlock.Builder targetBlock, Variable targetWasNull)
    {
        return expressionCompiler.compileInto(expression, targetBlock, targetWasNull, Optional.empty(), lets, treeNestingDepth);
    }

    int treeNestingDepth()
    {
        return treeNestingDepth;
    }

    Optional<InputReferenceExpression> tryInputReference(Expression expression)
    {
        return expressionCompiler.tryInputReference(expression, wasNull, lets);
    }

    Optional<BytecodeExpression> tryNonNullConstant(Expression expression)
    {
        return expressionCompiler.tryNonNullConstant(expression);
    }

    BytecodeExpression cachedInstance(MethodHandle factory)
    {
        return thisVariable.getField(cachedInstanceBinder.getCachedInstance(factory));
    }

    BytecodeExpression generateCall(ResolvedFunction function, List<BytecodeExpression> arguments)
    {
        return FunctionInvocationGenerator.generateBytecodeCall(this, functionManager, function, arguments);
    }

    CodeBlock.Builder block()
    {
        return block;
    }

    Variable wasNull()
    {
        return wasNull;
    }

    @Nullable
    ShortCircuitGuard shortCircuitGuard()
    {
        return shortCircuitGuard;
    }

    Variable thisVariable()
    {
        return thisVariable;
    }

    BytecodeExpression session()
    {
        return session;
    }

    ClassDefinition classDefinition()
    {
        return classDefinition;
    }

    LambdaCacheFields captureFreeLambdaFields(String methodName, Class<?> lambdaInterface)
    {
        return cachedInstanceBinder.captureFreeLambdaFields(methodName, lambdaInterface);
    }
}
