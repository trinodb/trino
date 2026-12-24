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

import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinFilterFunction;
import io.trino.operator.join.StandardJoinFilterFunction;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import jakarta.annotation.Nullable;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.reflect.Constructor;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.BiFunction;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.sql.gen.LambdaBytecodeGenerator.generateMethodsForLambda;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.HOURS;

public class JoinFilterFunctionCompiler
{
    private final FunctionManager functionManager;
    private final Metadata metadata;
    private final TypeManager typeManager;
    private final NonEvictableCache<JoinFilterCacheKey, JoinFilterFunctionFactory> joinFilterFunctionFactories;
    private final NonEvictableCache<JoinFilterCacheKey, DirectJoinFilterFunctionFactory> directJoinFilterFunctionFactories;
    // Structurally identical filters with different literals share one compiled template
    private final ClassTemplateCache<InternalJoinFilterFunction> filterTemplates;

    @Inject
    public JoinFilterFunctionCompiler(FunctionManager functionManager, Metadata metadata, TypeManager typeManager)
    {
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.joinFilterFunctionFactories = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .recordStats()
                        .maximumSize(1000));
        this.directJoinFilterFunctionFactories = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .maximumSize(1000)
                        .expireAfterAccess(1, HOURS));
        this.filterTemplates = new ClassTemplateCache<>(InternalJoinFilterFunction.class, 1000);
    }

    @Managed
    @Nested
    public CacheStatsMBean getJoinFilterFunctionFactoryStats()
    {
        return new CacheStatsMBean(joinFilterFunctionFactories);
    }

    @Nullable
    @Managed
    @Nested
    public CacheStatsMBean getJoinFilterTemplateCache()
    {
        return filterTemplates.getStats();
    }

    public JoinFilterFunctionFactory compileJoinFilterFunction(Expression filter, Map<Symbol, Integer> layout, int leftBlocksSize, CharVarcharCoercion charVarcharCoercion)
    {
        Expression canonicalFilter = canonicalizeReferences(filter, layout);
        try {
            return joinFilterFunctionFactories.get(
                    new JoinFilterCacheKey(canonicalFilter, leftBlocksSize, charVarcharCoercion),
                    () -> internalCompileFilterFunctionFactory(canonicalFilter, layout, leftBlocksSize, charVarcharCoercion));
        }
        catch (ExecutionException e) {
            throw new UncheckedExecutionException(e);
        }
    }

    private JoinFilterFunctionFactory internalCompileFilterFunctionFactory(Expression canonicalFilter, Map<Symbol, Integer> layout, int leftBlocksSize, CharVarcharCoercion charVarcharCoercion)
    {
        Class<? extends InternalJoinFilterFunction> internalJoinFilterFunction = compileInternalJoinFilterFunction(canonicalFilter, layout, leftBlocksSize, charVarcharCoercion);
        return new IsolatedJoinFilterFunctionFactory(internalJoinFilterFunction);
    }

    /**
     * Compiles a filter that reads the left and right pages passed to each call. The filter from
     * {@link #compileJoinFilterFunction} instead reads its left row from the pages of a build index.
     */
    public DirectJoinFilterFunctionFactory compileDirectJoinFilterFunction(Expression filter, Map<Symbol, Integer> layout, int leftBlocksSize, CharVarcharCoercion charVarcharCoercion)
    {
        Expression canonicalFilter = canonicalizeReferences(filter, layout);
        return uncheckedCacheGet(
                directJoinFilterFunctionFactories,
                new JoinFilterCacheKey(canonicalFilter, leftBlocksSize, charVarcharCoercion),
                () -> directJoinFilterFunctionFactory(compileInternalJoinFilterFunction(canonicalFilter, layout, leftBlocksSize, charVarcharCoercion)));
    }

    private static DirectJoinFilterFunctionFactory directJoinFilterFunctionFactory(Class<? extends InternalJoinFilterFunction> internalJoinFilterFunction)
    {
        Constructor<? extends InternalJoinFilterFunction> constructor;
        try {
            constructor = internalJoinFilterFunction.getConstructor(ConnectorSession.class);
        }
        catch (NoSuchMethodException e) {
            throw new RuntimeException(e);
        }
        return session -> {
            try {
                return constructor.newInstance(session);
            }
            catch (ReflectiveOperationException e) {
                throw new RuntimeException(e);
            }
        };
    }

    private Class<? extends InternalJoinFilterFunction> compileInternalJoinFilterFunction(Expression canonicalFilter, Map<Symbol, Integer> layout, int leftBlocksSize, CharVarcharCoercion charVarcharCoercion)
    {
        Map<Symbol, Integer> canonicalLayout = canonicalizeLayout(layout);
        try {
            return filterTemplates.defineClass(
                    canonicalFilter,
                    ImmutableList.of(leftBlocksSize, charVarcharCoercion),
                    (expression, bindings) -> defineInternalJoinFilterFunction(expression, canonicalLayout, leftBlocksSize, charVarcharCoercion, bindings));
        }
        catch (RuntimeException e) {
            if (isCompilerLimitExceeded(e)) {
                throw new TrinoException(
                        QUERY_EXCEEDED_COMPILER_LIMIT,
                        "Failed to execute query; the join condition may be too complex",
                        e);
            }
            throw e;
        }
    }

    private ClassDefinition defineInternalJoinFilterFunction(
            Expression filter,
            Map<Symbol, Integer> layout,
            int leftBlocksSize,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("JoinFilterFunction"))
                .access(PUBLIC, FINAL)
                .addInterface(InternalJoinFilterFunction.class);

        generateMethods(definition, filter, layout, leftBlocksSize, charVarcharCoercion, templateBindings);
        return definition;
    }

    private void generateMethods(
            ClassDefinition definition,
            Expression filter,
            Map<Symbol, Integer> layout,
            int leftBlocksSize,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        CachedInstanceBinder cachedInstances = new CachedInstanceBinder(definition);
        FieldDefinition sessionField = definition.field("session", ConnectorSession.class).access(PRIVATE, FINAL).build();

        Map<Lambda, MethodDefinition> compiledLambdas = generateMethodsForLambda(
                definition,
                cachedInstances,
                filter,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings);

        generateFilterMethod(definition, cachedInstances, compiledLambdas, filter, layout, leftBlocksSize, charVarcharCoercion, templateBindings, sessionField);
        generateConstructor(definition, sessionField, cachedInstances);
    }

    private static void generateConstructor(
            ClassDefinition definition,
            FieldDefinition sessionField,
            CachedInstanceBinder cachedInstances)
    {
        Parameter sessionParameter = arg("session", ConnectorSession.class);
        MethodDefinition constructor = definition.constructor(sessionParameter).access(PUBLIC);
        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();

        body.invokeSuperConstructor()
                .append(thisVariable.setField(sessionField, sessionParameter));
        cachedInstances.generateInitializations(thisVariable, body);
        body.ret();
    }

    private void generateFilterMethod(
            ClassDefinition definition,
            CachedInstanceBinder cachedInstances,
            Map<Lambda, MethodDefinition> compiledLambdas,
            Expression filter,
            Map<Symbol, Integer> layout,
            int leftBlocksSize,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings,
            FieldDefinition sessionField)
    {
        // int leftPosition, Page leftPage, int rightPosition, Page rightPage
        Parameter leftPosition = arg("leftPosition", int.class);
        Parameter leftPage = arg("leftPage", Page.class);
        Parameter rightPosition = arg("rightPosition", int.class);
        Parameter rightPage = arg("rightPage", Page.class);

        MethodDefinition method = definition.method("filter", boolean.class, leftPosition, leftPage, rightPosition, rightPage)
                .access(PUBLIC);
        if (isClassDumpEnabled()) {
            method.comment("Filter: " + filter);
        }

        CodeBlock.Builder body = method.body();
        Variable wasNull = body.declare("wasNull", constantFalse());

        BiFunction<Reference, Variable, BytecodeExpression> referenceCompiler = fieldReferenceCompiler(
                typeManager.getTypeOperators(),
                layout,
                leftPosition,
                leftPage,
                rightPosition,
                rightPage,
                leftBlocksSize);

        ExpressionBytecodeCompiler compiler = new ExpressionBytecodeCompiler(
                definition,
                cachedInstances,
                referenceCompiler,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings,
                compiledLambdas,
                method.thisVariable(),
                method.thisVariable().getField(sessionField));

        BytecodeExpression resultExpression = compiler.compile(filter, body, wasNull);
        Variable result = resultExpression instanceof Variable variable ? variable : body.declare("result", resultExpression);
        body.ret(wasNull.not().and(result));
    }

    public interface JoinFilterFunctionFactory
    {
        JoinFilterFunction create(ConnectorSession session, LongArrayList addresses, List<Page> pages);
    }

    @FunctionalInterface
    public interface DirectJoinFilterFunctionFactory
    {
        InternalJoinFilterFunction create(ConnectorSession session);
    }

    private static BiFunction<Reference, Variable, BytecodeExpression> fieldReferenceCompiler(
            TypeOperators typeOperators,
            Map<Symbol, Integer> layout,
            Parameter leftPosition,
            Parameter leftPage,
            Parameter rightPosition,
            Parameter rightPage,
            int leftBlocksSize)
    {
        return (reference, wasNull) -> {
            Integer field = layout.get(Symbol.from(reference));
            if (field == null) {
                throw new UnsupportedOperationException("Reference not found in join layout: " + reference.name());
            }
            if (field < leftBlocksSize) {
                return new InputReferenceExpression(
                        typeOperators,
                        reference.type(),
                        leftPage.invoke("getBlock", Block.class, constantInt(field)),
                        leftPosition,
                        wasNull);
            }
            return new InputReferenceExpression(
                    typeOperators,
                    reference.type(),
                    rightPage.invoke("getBlock", Block.class, constantInt(field - leftBlocksSize)),
                    rightPosition,
                    wasNull);
        };
    }

    /**
     * Replaces Reference names with their layout field positions, except names bound by an
     * enclosing lambda or LET, so cache keys depend on field positions, not symbol names.
     */
    private static Expression canonicalizeReferences(Expression expression, Map<Symbol, Integer> layout)
    {
        return ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<Set<String>>()
        {
            @Override
            public Expression rewriteReference(Reference node, Set<String> boundNames, ExpressionTreeRewriter<Set<String>> treeRewriter)
            {
                if (boundNames.contains(node.name())) {
                    return node;
                }
                Integer field = layout.get(Symbol.from(node));
                if (field != null) {
                    return new Reference(node.type(), String.valueOf(field));
                }
                return node;
            }

            @Override
            public Expression rewriteLambda(Lambda node, Set<String> boundNames, ExpressionTreeRewriter<Set<String>> treeRewriter)
            {
                Set<String> nested = ImmutableSet.<String>builder()
                        .addAll(boundNames)
                        .addAll(node.arguments().stream().map(Symbol::name).collect(toImmutableList()))
                        .build();
                return treeRewriter.defaultRewrite(node, nested);
            }

            @Override
            public Expression rewriteLet(Let node, Set<String> boundNames, ExpressionTreeRewriter<Set<String>> treeRewriter)
            {
                Expression value = treeRewriter.rewrite(node.value(), boundNames);
                Set<String> nested = ImmutableSet.<String>builder()
                        .addAll(boundNames)
                        .add(node.name().name())
                        .build();
                Expression body = treeRewriter.rewrite(node.body(), nested);
                if (value == node.value() && body == node.body()) {
                    return node;
                }
                return new Let(node.name(), value, body);
            }
        }, expression, ImmutableSet.of());
    }

    private static Map<Symbol, Integer> canonicalizeLayout(Map<Symbol, Integer> layout)
    {
        Map<Symbol, Integer> canonicalLayout = new HashMap<>(layout.size());
        for (Map.Entry<Symbol, Integer> entry : layout.entrySet()) {
            canonicalLayout.put(new Symbol(entry.getKey().type(), String.valueOf(entry.getValue())), entry.getValue());
        }
        return canonicalLayout;
    }

    private record JoinFilterCacheKey(Expression filter, int leftBlocksSize, CharVarcharCoercion charVarcharCoercion)
    {
        JoinFilterCacheKey
        {
            requireNonNull(filter, "filter is null");
            requireNonNull(charVarcharCoercion, "charVarcharCoercion is null");
        }
    }

    private static class IsolatedJoinFilterFunctionFactory
            implements JoinFilterFunctionFactory
    {
        private final Constructor<? extends InternalJoinFilterFunction> internalJoinFilterFunctionConstructor;
        private final Constructor<? extends JoinFilterFunction> isolatedJoinFilterFunctionConstructor;

        public IsolatedJoinFilterFunctionFactory(Class<? extends InternalJoinFilterFunction> internalJoinFilterFunction)
        {
            try {
                internalJoinFilterFunctionConstructor = internalJoinFilterFunction
                        .getConstructor(ConnectorSession.class);

                Class<? extends JoinFilterFunction> isolatedJoinFilterFunction = IsolatedClass.isolateHiddenClass(
                        JoinFilterFunction.class,
                        StandardJoinFilterFunction.class);
                isolatedJoinFilterFunctionConstructor = isolatedJoinFilterFunction.getConstructor(InternalJoinFilterFunction.class, LongArrayList.class, List.class);
            }
            catch (NoSuchMethodException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public JoinFilterFunction create(ConnectorSession session, LongArrayList addresses, List<Page> pages)
        {
            try {
                InternalJoinFilterFunction internalJoinFilterFunction = internalJoinFilterFunctionConstructor.newInstance(session);
                return isolatedJoinFilterFunctionConstructor.newInstance(internalJoinFilterFunction, addresses, pages);
            }
            catch (ReflectiveOperationException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
