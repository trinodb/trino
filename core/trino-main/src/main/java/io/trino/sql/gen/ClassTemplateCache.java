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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CompiledUnit;
import io.airlift.classfile.Placeholder;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.placeholder;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.sql.gen.ExpressionCompilerUtils.nonNullConstant;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.compileHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClassUnit;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

/**
 * Caches compiled {@link CompiledUnit} templates keyed on the expression structure with
 * constant values stripped. Non-boolean, non-null constants are bound through typed
 * {@link Placeholder} values, so structurally identical expressions with different literals
 * share one compiled unit while each defined hidden class receives its own bound values
 * without boxing or indirection.
 *
 * <p>Compilations whose bytecode derives from constant values (rather than referencing the
 * literal placeholders themselves) must call {@link Bindings#markValueDependent()} and are
 * never templated. A compilation that leaves out any parameterizable literal, or an
 * expression with more than {@value #MAX_TEMPLATE_LITERALS} parameterizable literals, skips
 * templating as well.
 */
public final class ClassTemplateCache<T>
{
    // Expressions with thousands of literals are rarely structurally reused and turning every
    // integer or slice literal into a distinct Placeholder bloats the constant pool.
    private static final int MAX_TEMPLATE_LITERALS = 1024;

    private final Class<T> superType;
    @Nullable
    private final NonEvictableCache<TemplateKey, ClassTemplate> cache;
    @Nullable
    private final CacheStatsMBean cacheStats;

    private record TemplateKey(Expression normalized, List<Boolean> nonNullLiterals, List<?> extra) {}

    private record LiteralAnalysis(
            Expression normalized,
            List<Boolean> nonNullLiterals,
            List<Constant> literals) {}

    private record UnaliasedExpression(Expression expression, Map<Constant, Integer> literalOrdinals) {}

    private record ClassTemplate(
            CompiledUnit unit,
            Placeholder<Object> descriptionPlaceholder,
            List<Placeholder<?>> literalPlaceholders) {}

    public ClassTemplateCache(Class<T> superType, int cacheSize)
    {
        this.superType = requireNonNull(superType, "superType is null");
        if (cacheSize > 0) {
            cache = buildNonEvictableCache(
                    CacheBuilder.newBuilder()
                            .recordStats()
                            .maximumSize(cacheSize));
            cacheStats = new CacheStatsMBean(cache);
        }
        else {
            cache = null;
            cacheStats = null;
        }
    }

    @Nullable
    public CacheStatsMBean getStats()
    {
        return cacheStats;
    }

    /**
     * Defines a class for the given expression, reusing a cached template when a class for
     * a structurally identical expression was already generated. The generator receives an
     * expression with unique {@link Constant} node identities for every parameterizable literal
     * and fresh {@link Bindings}, and is only invoked on a template miss. A {@code toString}
     * method returning a description of the expression is added to every class, so the
     * generator must not declare its own.
     *
     * @param expression the expression the class is generated from
     * @param extraKey non-expression inputs that affect the generated bytecode
     */
    public Class<? extends T> defineClass(
            Expression expression,
            List<?> extraKey,
            BiFunction<Expression, Bindings, ClassDefinition> generator)
    {
        return defineClass(expression, extraKey, generator, _ -> {});
    }

    public Class<? extends T> defineClass(
            Expression expression,
            List<?> extraKey,
            BiFunction<Expression, Bindings, ClassDefinition> generator,
            Consumer<CompiledUnit> unitValidator)
    {
        requireNonNull(expression, "expression is null");
        requireNonNull(extraKey, "extraKey is null");
        requireNonNull(generator, "generator is null");
        requireNonNull(unitValidator, "unitValidator is null");

        // dumped classes retain debug attributes and unique names, which templates skip
        if (cache == null || isClassDumpEnabled()) {
            return defineClassWithoutTemplate(expression, extraKey, generator, unitValidator);
        }

        List<?> extraCopy = ImmutableList.copyOf(extraKey);
        LiteralAnalysis analysis = analyzeLiterals(expression);
        if (analysis.literals().size() > MAX_TEMPLATE_LITERALS) {
            return defineClassWithoutTemplate(expression, extraCopy, generator, unitValidator);
        }
        Description description = new Description(superType, expression, extraCopy);
        TemplateKey templateKey = new TemplateKey(analysis.normalized(), analysis.nonNullLiterals(), extraCopy);
        ClassTemplate template = cache.getIfPresent(templateKey);
        if (template != null) {
            return defineFromTemplate(template, analysis.literals(), description);
        }

        UnaliasedExpression unaliased = unaliasLiterals(expression, analysis.literals());
        Placeholder<Object> descriptionPlaceholder = Placeholder.of("description", Object.class);
        Bindings bindings = Bindings.templated(unaliased.literalOrdinals(), analysis.literals().size());
        ClassDefinition classDefinition = requireNonNull(generator.apply(unaliased.expression(), bindings), "generator returned null");
        generateToString(classDefinition, placeholder(descriptionPlaceholder));
        CompiledUnit unit = compileHiddenClassUnit(classDefinition.build());
        unitValidator.accept(unit);

        ImmutableMap.Builder<Placeholder<?>, Object> values = ImmutableMap.builderWithExpectedSize(analysis.literals().size() + 1);
        values.put(descriptionPlaceholder, description);
        for (int i = 0; i < analysis.literals().size(); i++) {
            Placeholder<?> literalPlaceholder = bindings.literalPlaceholder(i);
            if (literalPlaceholder != null) {
                values.put(literalPlaceholder, analysis.literals().get(i).value());
            }
        }
        Class<? extends T> clazz = defineHiddenClassUnit(unit.bind(values.buildOrThrow()), superType);
        if (!bindings.isValueDependent() && bindings.allLiteralsBound()) {
            cache.put(templateKey, new ClassTemplate(unit, descriptionPlaceholder, bindings.allLiteralPlaceholders()));
        }
        return clazz;
    }

    /**
     * Defines a class the same way {@link #defineClass} does on a template miss, but without
     * computing a template key or consulting the cache at all. For an expression the caller
     * already knows can never serve as a template, such as an IN list whose lookup set and
     * switch labels derive from the values, this skips a structural traversal and a full copy
     * of the expression. The generated class still gets the same self-describing {@code toString}
     * a templated class does.
     */
    public Class<? extends T> defineClassWithoutTemplate(
            Expression expression,
            List<?> extraKey,
            BiFunction<Expression, Bindings, ClassDefinition> generator,
            Consumer<CompiledUnit> unitValidator)
    {
        requireNonNull(expression, "expression is null");
        requireNonNull(extraKey, "extraKey is null");
        requireNonNull(generator, "generator is null");
        requireNonNull(unitValidator, "unitValidator is null");

        List<?> extraCopy = ImmutableList.copyOf(extraKey);
        Description description = new Description(superType, expression, extraCopy);
        Bindings bindings = Bindings.direct();
        ClassDefinition classDefinition = requireNonNull(generator.apply(expression, bindings), "generator returned null");
        generateToString(classDefinition, boundConstant(description, Object.class));
        CompiledUnit unit = compileHiddenClassUnit(classDefinition.build());
        unitValidator.accept(unit);
        return defineHiddenClassUnit(unit, superType);
    }

    private Class<? extends T> defineFromTemplate(ClassTemplate template, List<Constant> literals, Description description)
    {
        ImmutableMap.Builder<Placeholder<?>, Object> values = ImmutableMap.builderWithExpectedSize(literals.size() + 1);
        values.put(template.descriptionPlaceholder(), description);
        List<Placeholder<?>> literalPlaceholders = template.literalPlaceholders();
        for (int i = 0; i < literalPlaceholders.size(); i++) {
            values.put(literalPlaceholders.get(i), literals.get(i).value());
        }
        return defineHiddenClassUnit(template.unit().bind(values.buildOrThrow()), superType);
    }

    private static void generateToString(ClassDefinition classDefinition, BytecodeExpression description)
    {
        classDefinition.method("toString", String.class)
                .access(PUBLIC)
                .body()
                .ret(description.invoke("toString", String.class));
    }

    /**
     * Walks the expression once to produce the structure shared by every expression using this
     * template (parameterizable constants stripped; boolean constants stay because they compile
     * to bytecode constants, and null constants stay because they compile to a different shape
     * than bound ones), that structure's null pattern, and the parameterizable literal nodes in
     * traversal order.
     */
    private static LiteralAnalysis analyzeLiterals(Expression expression)
    {
        ImmutableList.Builder<Boolean> nonNullLiterals = ImmutableList.builder();
        List<Constant> literals = new ArrayList<>();
        Expression normalized = ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<Void>()
        {
            @Override
            public Expression rewriteConstant(Constant node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                if (node.type().getJavaType() == boolean.class) {
                    return node;
                }
                boolean nonNull = node.value() != null;
                nonNullLiterals.add(nonNull);
                if (!nonNull) {
                    return node;
                }
                literals.add(node);
                return new Constant(node.type(), null);
            }
        }, expression);
        return new LiteralAnalysis(normalized, nonNullLiterals.build(), ImmutableList.copyOf(literals));
    }

    private static UnaliasedExpression unaliasLiterals(Expression expression, List<Constant> literals)
    {
        Map<Constant, Integer> literalOrdinals = new IdentityHashMap<>(literals.size());
        boolean hasAliasedLiterals = false;
        for (int ordinal = 0; ordinal < literals.size(); ordinal++) {
            if (literalOrdinals.putIfAbsent(literals.get(ordinal), ordinal) != null) {
                hasAliasedLiterals = true;
                break;
            }
        }
        if (!hasAliasedLiterals) {
            return new UnaliasedExpression(expression, literalOrdinals);
        }
        Map<Constant, Integer> uniqueOrdinals = new IdentityHashMap<>(literals.size());
        int[] nextOrdinal = {0};
        Expression rewritten = ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<Void>()
        {
            @Override
            public Expression rewriteConstant(Constant node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                if (node.type().getJavaType() == boolean.class || node.value() == null) {
                    return node;
                }
                int ordinal = nextOrdinal[0]++;
                Constant unique = uniqueOrdinals.containsKey(node) ? new Constant(node.type(), node.value()) : node;
                uniqueOrdinals.put(unique, ordinal);
                return unique;
            }
        }, expression);
        return new UnaliasedExpression(rewritten, uniqueOrdinals);
    }

    private static BytecodeExpression directConstant(Object value, Class<?> javaType)
    {
        if (value == null) {
            return defaultValue(accessibleType(javaType));
        }
        return nonNullConstant(value, javaType);
    }

    public static final class Bindings
    {
        @Nullable
        private final Map<Constant, Integer> literalOrdinals;
        @Nullable
        private final Placeholder<?>[] literalPlaceholders;
        private boolean valueDependent;

        private Bindings(
                @Nullable Map<Constant, Integer> literalOrdinals,
                @Nullable Placeholder<?>[] literalPlaceholders)
        {
            this.literalOrdinals = literalOrdinals;
            this.literalPlaceholders = literalPlaceholders;
        }

        @VisibleForTesting
        static Bindings direct()
        {
            return new Bindings(null, null);
        }

        private static Bindings templated(Map<Constant, Integer> literalOrdinals, int literalCount)
        {
            return new Bindings(literalOrdinals, new Placeholder<?>[literalCount]);
        }

        public BytecodeExpression constant(Constant constant)
        {
            requireNonNull(constant, "constant is null");
            Object value = constant.value();
            Class<?> javaType = constant.type().getJavaType();
            if (value == null || javaType == boolean.class) {
                return directConstant(value, javaType);
            }
            if (literalOrdinals != null) {
                Integer ordinal = literalOrdinals.get(constant);
                if (ordinal != null) {
                    Placeholder<?> literalPlaceholder = literalPlaceholders[ordinal];
                    if (literalPlaceholder == null) {
                        literalPlaceholder = Placeholder.of("literal_" + ordinal, accessibleType(javaType));
                        literalPlaceholders[ordinal] = literalPlaceholder;
                    }
                    return placeholder(literalPlaceholder);
                }
            }
            return directConstant(value, javaType);
        }

        public void markValueDependent()
        {
            valueDependent = true;
        }

        @VisibleForTesting
        boolean isValueDependent()
        {
            return valueDependent;
        }

        private boolean allLiteralsBound()
        {
            if (literalPlaceholders == null) {
                return false;
            }
            for (Placeholder<?> literalPlaceholder : literalPlaceholders) {
                if (literalPlaceholder == null) {
                    return false;
                }
            }
            return true;
        }

        @Nullable
        private Placeholder<?> literalPlaceholder(int ordinal)
        {
            return literalPlaceholders == null ? null : literalPlaceholders[ordinal];
        }

        private List<Placeholder<?>> allLiteralPlaceholders()
        {
            return ImmutableList.copyOf(requireNonNull(literalPlaceholders, "literalPlaceholders is null"));
        }
    }

    /**
     * The generated toString description: the super type, the expression with its literal
     * values, and any extra key. Instances of the generated hidden class describe
     * themselves with it in debuggers and logs.
     *
     * <p>The description is rendered on first use rather than on compilation. Rendering an
     * expression renders its constants, and rendering a constant materializes its value as
     * a single position block, so a compilation that describes itself eagerly pays for every
     * literal it holds. Nothing asks a generated instance to describe itself unless a
     * debugger or a log line does, so that cost is not paid at all in a running engine.
     */
    private static final class Description
    {
        private final Supplier<String> description;

        private Description(Class<?> superType, Expression expression, List<?> extra)
        {
            this.description = Suppliers.memoize(() -> {
                String string = expression.toString();
                if (string.length() > 1000) {
                    string = string.substring(0, 1000) + "...";
                }
                return superType.getSimpleName() + "{" + string + (extra.isEmpty() ? "" : ", " + extra) + "}";
            });
        }

        @Override
        public String toString()
        {
            return description.get();
        }
    }
}
