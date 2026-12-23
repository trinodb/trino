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

import com.google.common.base.Suppliers;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.airlift.bytecode.ClassDefinition;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.sql.gen.BytecodeUtils.generateToString;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.defineHiddenClassFromBytes;
import static io.trino.util.CompilerUtils.generateHiddenClassBytes;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static java.util.Objects.requireNonNull;

/**
 * Caches generated class bytes keyed on the expression structure with constant values
 * stripped. All non-boolean constants live in the class data, so structurally identical
 * expressions with different literals can share one compiled template: a cache hit assembles
 * fresh class data from the current literals and defines the cached bytes directly,
 * skipping expression compilation and bytecode serialization entirely.
 *
 * <p>Compilations whose bytecode or class data derives from constant values (rather than
 * holding the literal value objects themselves) must call
 * {@link CallSiteBinder#markValueDependent()} and are never templated. A compilation
 * whose class data leaves out a literal is not templated either.
 */
public final class ClassTemplateCache<T>
{
    private final Class<T> superType;
    @Nullable
    private final NonEvictableCache<TemplateKey, ClassTemplate> cache;
    @Nullable
    private final CacheStatsMBean cacheStats;

    private record TemplateKey(Expression normalized, List<Boolean> nonNullLiterals, List<?> extra) {}

    /**
     * Everything {@link #defineClass} needs from one walk of the expression: the structure
     * shared by every expression using this template, that structure's null pattern, and the
     * parameterizable literal nodes themselves, in traversal order, for building or reading a
     * template's class data.
     */
    private record LiteralAnalysis(Expression normalized, List<Boolean> nonNullLiterals, List<Constant> parameterizableLiterals) {}

    private record ClassTemplate(byte[] bytecode, List<SlotRecipe> recipe) {}

    private sealed interface SlotRecipe {}

    /**
     * A class data slot holding a structural value: a method handle, a type, or another
     * constant that is not a literal of the expression.
     */
    private record FixedSlot(Object value)
            implements SlotRecipe {}

    /**
     * A class data slot holding the value of the expression literals at the given ordinals.
     * Multiple ordinals appear when the same literal object was deduplicated into one binding,
     * in which case a template use requires the literals at all ordinals to still be equal.
     */
    private record LiteralSlot(int[] ordinals)
            implements SlotRecipe {}

    /**
     * The class data slot holding the generated toString description. The description
     * describes the literal values, so every template use takes a description of the
     * expression at hand instead of replaying the one from the first compilation.
     */
    private record DescriptionSlot()
            implements SlotRecipe {}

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
     * a structurally identical expression was already generated. The generator receives a
     * fresh binder and is only invoked on a template miss. A toString method returning a
     * description of the expression is added to every class, so the generator must not
     * declare its own.
     *
     * @param expression the expression the class is generated from; the literal value
     *         instances of this expression must be exactly the objects the generator binds
     * @param extraKey non-expression inputs that affect the generated bytecode
     */
    public Class<? extends T> defineClass(Expression expression, List<?> extraKey, Function<CallSiteBinder, ClassDefinition> generator)
    {
        // dumped classes retain debug attributes and unique names, which templates skip
        if (cache == null || isClassDumpEnabled()) {
            return defineClassWithoutTemplate(expression, extraKey, generator);
        }

        Description description = new Description(superType, expression, extraKey);
        LiteralAnalysis literals = analyzeLiterals(expression);
        TemplateKey templateKey = new TemplateKey(literals.normalized(), literals.nonNullLiterals(), extraKey);
        ClassTemplate template = cache.getIfPresent(templateKey);
        if (template != null) {
            Optional<List<Object>> classData = assembleClassData(template.recipe(), literals.parameterizableLiterals(), description);
            if (classData.isPresent()) {
                return defineHiddenClassFromBytes(template.bytecode(), superType, classData.get());
            }
        }

        CallSiteBinder callSiteBinder = new CallSiteBinder();
        ClassDefinition classDefinition = generator.apply(callSiteBinder);
        // bound after the generator, so the description slot is identified by its binding id
        Binding descriptionBinding = callSiteBinder.bind(description, Object.class);
        generateToString(classDefinition, descriptionBinding);
        byte[] bytecode = generateHiddenClassBytes(classDefinition);
        List<Object> classData = callSiteBinder.getClassData();
        Class<? extends T> clazz = defineHiddenClassFromBytes(bytecode, superType, classData);
        if (!callSiteBinder.isValueDependent()) {
            buildRecipe(classData, literals.parameterizableLiterals(), descriptionBinding.getBindingId())
                    .ifPresent(recipe -> cache.put(templateKey, new ClassTemplate(bytecode, recipe)));
        }
        return clazz;
    }

    /**
     * Defines a class the same way {@link #defineClass} does on a template miss, but without
     * computing a template key or consulting the cache at all. For an expression the caller
     * already knows can never serve as a template, such as an IN list whose lookup set and
     * switch labels derive from the values, this skips a structural traversal and a full copy
     * of the expression that {@link #defineClass} would otherwise do only to discover the same
     * thing once the generator calls {@link CallSiteBinder#markValueDependent()}. The generated
     * class still gets the same self-describing toString a templated class does.
     */
    public Class<? extends T> defineClassWithoutTemplate(Expression expression, List<?> extraKey, Function<CallSiteBinder, ClassDefinition> generator)
    {
        Description description = new Description(superType, expression, extraKey);
        CallSiteBinder callSiteBinder = new CallSiteBinder();
        ClassDefinition classDefinition = generator.apply(callSiteBinder);
        generateToString(classDefinition, callSiteBinder.bind(description, Object.class));
        return defineHiddenClass(classDefinition, superType, callSiteBinder.getClassData());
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

    /**
     * Walks the expression once to produce everything {@link #defineClass} needs from it: the
     * structure shared by every expression using this template (parameterizable constants
     * stripped; boolean constants stay because they compile to bytecode constants, and null
     * constants stay because they compile to a different shape than bound ones), that
     * structure's null pattern, and the parameterizable literal nodes themselves, in
     * traversal order, for building or reading a template's class data.
     */
    private static LiteralAnalysis analyzeLiterals(Expression expression)
    {
        ImmutableList.Builder<Boolean> nonNullLiterals = ImmutableList.builder();
        ImmutableList.Builder<Constant> parameterizableLiterals = ImmutableList.builder();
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
                parameterizableLiterals.add(node);
                return new Constant(node.type(), null);
            }
        }, expression);
        return new LiteralAnalysis(normalized, nonNullLiterals.build(), parameterizableLiterals.build());
    }

    private static Optional<List<SlotRecipe>> buildRecipe(List<Object> classData, List<Constant> literals, long descriptionBindingId)
    {
        // literal values are matched by identity: this is exactly how the binder deduplicated
        // them, so a class data slot holding a literal value maps back to its ordinals
        Map<Object, List<Integer>> literalOrdinals = new IdentityHashMap<>();
        for (int ordinal = 0; ordinal < literals.size(); ordinal++) {
            literalOrdinals.computeIfAbsent(literals.get(ordinal).value(), _ -> new ArrayList<>()).add(ordinal);
        }

        BitSet boundOrdinals = new BitSet(literals.size());
        ImmutableList.Builder<SlotRecipe> recipe = ImmutableList.builder();
        for (int slot = 0; slot < classData.size(); slot++) {
            if (slot == descriptionBindingId) {
                recipe.add(new DescriptionSlot());
                continue;
            }
            List<Integer> ordinals = literalOrdinals.get(classData.get(slot));
            if (ordinals != null) {
                for (int ordinal : ordinals) {
                    boundOrdinals.set(ordinal);
                }
                recipe.add(new LiteralSlot(Ints.toArray(ordinals)));
            }
            else {
                recipe.add(new FixedSlot(classData.get(slot)));
            }
        }
        // a literal missing from class data keeps its first value on a template hit
        if (boundOrdinals.cardinality() != literals.size()) {
            return Optional.empty();
        }
        return Optional.of(recipe.build());
    }

    private static Optional<List<Object>> assembleClassData(List<SlotRecipe> recipe, List<Constant> literals, Description description)
    {
        ImmutableList.Builder<Object> classData = ImmutableList.builder();
        for (SlotRecipe slot : recipe) {
            switch (slot) {
                case FixedSlot fixed -> classData.add(fixed.value());
                case DescriptionSlot _ -> classData.add(description);
                case LiteralSlot literal -> {
                    Constant value = literals.get(literal.ordinals()[0]);
                    for (int ordinal : literal.ordinals()) {
                        // Equal IR literals may share a slot. Value equality alone is insufficient:
                        // for example, JSON grouping equality ignores observable representation differences.
                        if (!literals.get(ordinal).equals(value)) {
                            return Optional.empty();
                        }
                    }
                    classData.add(value.value());
                }
            }
        }
        return Optional.of(classData.build());
    }
}
