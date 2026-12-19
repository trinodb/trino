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
import com.google.common.collect.ImmutableSortedMap;
import com.google.common.primitives.Ints;
import io.airlift.bytecode.ClassDefinition;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.ResolvedFunction.PartialApplication;
import io.trino.spi.type.Type;
import io.trino.sql.gen.CallSiteBinder.DerivedBinding;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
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
 * expressions with different literals share one compiled template: a cache hit assembles
 * fresh class data from the current literals and defines the cached bytes directly,
 * skipping expression compilation and bytecode serialization entirely.
 *
 * <p>Class data values derived from constant arguments (such as precomputed partial
 * evaluation state) can still be templated by registering them through
 * {@link CallSiteBinder#bindDerived}, which records how to recompute the slot on a
 * template hit. Compilations whose bytecode itself depends on constant values (such as
 * switch labels derived from literals) must call {@link CallSiteBinder#markValueDependent()}
 * and are never templated.
 */
public final class ClassTemplateCache<T>
{
    private final Class<T> superType;
    @Nullable
    private final NonEvictableCache<TemplateKey, ClassTemplate> cache;
    @Nullable
    private final CacheStatsMBean cacheStats;

    private record TemplateKey(Expression normalized, List<Boolean> nonNullLiterals, List<?> extra) {}

    private record ParameterizedLiteral(Object sourceNode, Type type, Object value)
    {
        boolean matches(ParameterizedLiteral other)
        {
            if (!type.equals(other.type)) {
                return false;
            }
            // Equal IR literals may share a slot. Value equality alone is insufficient:
            // for example, JSON grouping equality ignores observable representation differences.
            if (sourceNode instanceof Constant left && other.sourceNode instanceof Constant right) {
                return left.equals(right);
            }
            return Objects.equals(value, other.value);
        }

        io.trino.spi.expression.Constant toSpiConstant()
        {
            if (sourceNode instanceof io.trino.spi.expression.Constant spiConstant) {
                return spiConstant;
            }
            return new io.trino.spi.expression.Constant(value, type);
        }
    }

    /**
     * Everything {@link #defineClass} needs from one walk of the expression: the structure
     * shared by every expression using this template, that structure's null pattern, and the
     * parameterizable literals themselves, in traversal order, for building or reading a
     * template's class data.
     */
    private record LiteralAnalysis(Expression normalized, List<Boolean> nonNullLiterals, List<ParameterizedLiteral> parameterizableLiterals) {}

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
     * Multiple ordinals appear when equal literals were deduplicated into one binding, in
     * which case a template use requires the literals at all ordinals to still be equal.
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

    /**
     * A class data slot holding a value derived from one or more bound constants
     * (for example, precomputed partial evaluation state). On a template hit, the value
     * is recomputed from the new expression's constants.
     */
    private record DerivedSlot(
            List<DerivedArgument> arguments,
            Function<List<io.trino.spi.expression.Constant>, Optional<Object>> recomputeValue)
            implements SlotRecipe {}

    private sealed interface DerivedArgument
    {
        record FromLiteral(int[] ordinals)
                implements DerivedArgument {}

        record Fixed(io.trino.spi.expression.Constant constant)
                implements DerivedArgument {}
    }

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
            buildRecipe(classData, literals.parameterizableLiterals(), callSiteBinder.getDerivedBindings(), descriptionBinding.getBindingId())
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
     * structure shared by every expression using this template (parameterizable constants and
     * bound partial-evaluation constants stripped; boolean constants stay because they compile
     * to bytecode constants, and null constants stay because they compile to a different shape
     * than bound ones), that structure's null pattern, and the parameterizable literals
     * themselves, in traversal order, for building or reading a template's class data.
     */
    private static LiteralAnalysis analyzeLiterals(Expression expression)
    {
        ImmutableList.Builder<Boolean> nonNullLiterals = ImmutableList.builder();
        ImmutableList.Builder<ParameterizedLiteral> parameterizableLiterals = ImmutableList.builder();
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
                parameterizableLiterals.add(new ParameterizedLiteral(node, node.type(), node.value()));
                return new Constant(node.type(), null);
            }

            @Override
            public Expression rewriteCall(Call node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                ResolvedFunction function = node.function();
                if (function.partialApplication().isPresent()) {
                    PartialApplication application = function.partialApplication().orElseThrow();
                    ImmutableSortedMap.Builder<Integer, io.trino.spi.expression.Constant> normalizedBounds = ImmutableSortedMap.naturalOrder();
                    boolean changed = false;
                    for (Entry<Integer, io.trino.spi.expression.Constant> entry : application.boundArguments().entrySet()) {
                        io.trino.spi.expression.Constant bound = entry.getValue();
                        if (bound.getType().getJavaType() == boolean.class) {
                            normalizedBounds.put(entry.getKey(), bound);
                            continue;
                        }
                        boolean nonNull = bound.getValue() != null;
                        nonNullLiterals.add(nonNull);
                        if (!nonNull) {
                            normalizedBounds.put(entry.getKey(), bound);
                            continue;
                        }
                        parameterizableLiterals.add(new ParameterizedLiteral(bound, bound.getType(), bound.getValue()));
                        normalizedBounds.put(entry.getKey(), new io.trino.spi.expression.Constant(null, bound.getType()));
                        changed = true;
                    }
                    if (changed) {
                        function = new ResolvedFunction(
                                function.signature(),
                                function.catalogHandle(),
                                function.functionId(),
                                function.functionKind(),
                                function.deterministic(),
                                function.neverFails(),
                                function.functionNullability(),
                                function.typeDependencies(),
                                function.functionDependencies(),
                                Optional.of(new PartialApplication(application.originalSignature(), normalizedBounds.buildOrThrow())));
                    }
                }
                List<Expression> originalArguments = node.arguments();
                ImmutableList.Builder<Expression> rewrittenArguments = ImmutableList.builderWithExpectedSize(originalArguments.size());
                boolean argumentsChanged = false;
                for (Expression argument : originalArguments) {
                    Expression rewritten = treeRewriter.rewrite(argument, context);
                    if (rewritten != argument) {
                        argumentsChanged = true;
                    }
                    rewrittenArguments.add(rewritten);
                }
                if (function == node.function() && !argumentsChanged) {
                    return node;
                }
                return new Call(function, argumentsChanged ? rewrittenArguments.build() : originalArguments);
            }
        }, expression);
        return new LiteralAnalysis(normalized, nonNullLiterals.build(), parameterizableLiterals.build());
    }

    private static Optional<List<SlotRecipe>> buildRecipe(
            List<Object> classData,
            List<ParameterizedLiteral> literals,
            Map<Integer, DerivedBinding> derivedBindings,
            long descriptionBindingId)
    {
        // literal values are matched by identity: this is exactly how the binder deduplicated
        // them, so a class data slot holding a literal value maps back to its ordinals
        Map<Object, List<Integer>> literalOrdinals = new IdentityHashMap<>();
        Map<Object, List<Integer>> sourceNodeOrdinals = derivedBindings.isEmpty() ? null : new IdentityHashMap<>();
        for (int ordinal = 0; ordinal < literals.size(); ordinal++) {
            ParameterizedLiteral literal = literals.get(ordinal);
            if (literal.sourceNode() instanceof Constant) {
                literalOrdinals.computeIfAbsent(literal.value(), _ -> new ArrayList<>()).add(ordinal);
            }
            else if (sourceNodeOrdinals != null) {
                sourceNodeOrdinals.computeIfAbsent(literal.sourceNode(), _ -> new ArrayList<>()).add(ordinal);
            }
        }

        boolean[] coveredOrdinals = new boolean[literals.size()];
        ImmutableList.Builder<SlotRecipe> recipe = ImmutableList.builder();
        for (int slot = 0; slot < classData.size(); slot++) {
            if (slot == descriptionBindingId) {
                recipe.add(new DescriptionSlot());
                continue;
            }
            DerivedBinding derived = derivedBindings.get(slot);
            if (derived != null) {
                ImmutableList.Builder<DerivedArgument> arguments = ImmutableList.builderWithExpectedSize(derived.sourceConstants().size());
                for (io.trino.spi.expression.Constant sourceConstant : derived.sourceConstants()) {
                    if (sourceConstant.getType().getJavaType() == boolean.class || sourceConstant.getValue() == null) {
                        // Booleans and nulls are part of the template key and stay fixed for this template
                        arguments.add(new DerivedArgument.Fixed(sourceConstant));
                    }
                    else {
                        List<Integer> ordinals = sourceNodeOrdinals.get(sourceConstant);
                        if (ordinals == null) {
                            return Optional.empty();
                        }
                        for (int ordinal : ordinals) {
                            coveredOrdinals[ordinal] = true;
                        }
                        arguments.add(new DerivedArgument.FromLiteral(Ints.toArray(ordinals)));
                    }
                }
                recipe.add(new DerivedSlot(arguments.build(), derived.recomputeValue()));
                continue;
            }
            List<Integer> ordinals = literalOrdinals.get(classData.get(slot));
            if (ordinals != null) {
                for (int ordinal : ordinals) {
                    coveredOrdinals[ordinal] = true;
                }
                recipe.add(new LiteralSlot(Ints.toArray(ordinals)));
            }
            else {
                recipe.add(new FixedSlot(classData.get(slot)));
            }
        }

        // Every parameterizable literal must be bound by at least one slot; otherwise
        // deduplication (such as equal lambdas merged into one method) dropped a literal
        // whose value could differ on a later template hit.
        for (boolean covered : coveredOrdinals) {
            if (!covered) {
                return Optional.empty();
            }
        }

        return Optional.of(recipe.build());
    }

    private static Optional<List<Object>> assembleClassData(List<SlotRecipe> recipe, List<ParameterizedLiteral> literals, Description description)
    {
        ImmutableList.Builder<Object> classData = ImmutableList.builder();
        for (SlotRecipe slot : recipe) {
            switch (slot) {
                case FixedSlot fixed -> classData.add(fixed.value());
                case DescriptionSlot _ -> classData.add(description);
                case LiteralSlot literal -> {
                    ParameterizedLiteral value = literals.get(literal.ordinals()[0]);
                    for (int ordinal : literal.ordinals()) {
                        if (!literals.get(ordinal).matches(value)) {
                            return Optional.empty();
                        }
                    }
                    classData.add(value.value());
                }
                case DerivedSlot derived -> {
                    ImmutableList.Builder<io.trino.spi.expression.Constant> derivedArguments = ImmutableList.builderWithExpectedSize(derived.arguments().size());
                    for (DerivedArgument argument : derived.arguments()) {
                        switch (argument) {
                            case DerivedArgument.FromLiteral fromLiteral -> {
                                ParameterizedLiteral value = literals.get(fromLiteral.ordinals()[0]);
                                for (int ordinal : fromLiteral.ordinals()) {
                                    if (!literals.get(ordinal).matches(value)) {
                                        return Optional.empty();
                                    }
                                }
                                derivedArguments.add(value.toSpiConstant());
                            }
                            case DerivedArgument.Fixed fixed -> derivedArguments.add(fixed.constant());
                        }
                    }
                    Optional<Object> computed = derived.recomputeValue().apply(derivedArguments.build());
                    if (computed.isEmpty()) {
                        return Optional.empty();
                    }
                    classData.add(computed.orElseThrow());
                }
            }
        }
        return Optional.of(classData.build());
    }
}
