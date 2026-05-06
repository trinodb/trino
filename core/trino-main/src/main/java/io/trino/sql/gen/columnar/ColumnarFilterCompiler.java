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
package io.trino.sql.gen.columnar;

import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.airlift.bytecode.expression.BytecodeExpressions;
import io.airlift.log.Logger;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageFieldsToInputParametersRewriter;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.add;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantTrue;
import static io.airlift.bytecode.expression.BytecodeExpressions.inlineIf;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.gen.columnar.FilterEvaluator.isNotExpression;
import static io.trino.sql.gen.columnar.IsNotNullColumnarFilter.createIsNotNullColumnarFilter;
import static io.trino.sql.gen.columnar.IsNullColumnarFilter.createIsNullColumnarFilter;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

public class ColumnarFilterCompiler
{
    private static final Logger log = Logger.get(ColumnarFilterCompiler.class);

    private final PlannerContext plannerContext;
    private final FunctionManager functionManager;
    private final Metadata metadata;
    // Optional is used to cache failure to generate filter for unsupported cases
    private final NonEvictableCache<CacheKey, Optional<Class<? extends ColumnarFilter>>> filterCache;
    private final CacheStatsMBean filterCacheStats;
    // One generated IN class per (value type, set class), shared across dynamic filters.
    private final NonEvictableCache<InSetDynamicFilterKey, Class<? extends ColumnarFilter>> inSetDynamicFilterCache;
    // Structurally identical filters with different literals share one compiled template
    private final ClassTemplateCache<ColumnarFilter> filterTemplates;

    @Inject
    public ColumnarFilterCompiler(PlannerContext plannerContext, CompilerConfig config)
    {
        this(plannerContext, config.getExpressionCacheSize());
    }

    public ColumnarFilterCompiler(PlannerContext plannerContext, int expressionCacheSize)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.functionManager = plannerContext.getFunctionManager();
        this.metadata = plannerContext.getMetadata();
        this.filterTemplates = new ClassTemplateCache<>(ColumnarFilter.class, expressionCacheSize);
        if (expressionCacheSize > 0) {
            filterCache = buildNonEvictableCache(
                    CacheBuilder.newBuilder()
                            .recordStats()
                            .maximumSize(expressionCacheSize));
            filterCacheStats = new CacheStatsMBean(filterCache);
        }
        else {
            filterCache = null;
            filterCacheStats = null;
        }
        inSetDynamicFilterCache = buildNonEvictableCache(CacheBuilder.newBuilder().maximumSize(64));
    }

    @Nullable
    @Managed
    @Nested
    public CacheStatsMBean getFilterCache()
    {
        return filterCacheStats;
    }

    @Nullable
    @Managed
    @Nested
    public CacheStatsMBean getFilterTemplateCache()
    {
        return filterTemplates.getStats();
    }

    PlannerContext getPlannerContext()
    {
        return plannerContext;
    }

    public Optional<Supplier<ColumnarFilter>> generateFilter(CharVarcharCoercion charVarcharCoercion, Expression filter, Map<Symbol, Integer> layout)
    {
        return generateFilter(charVarcharCoercion, filter, layout, false);
    }

    // dynamicFilter=true routes IN predicates to a separate per-type class, bypassing filterCache so
    // their large value lists are not retained in the cache.
    public Optional<Supplier<ColumnarFilter>> generateFilter(CharVarcharCoercion charVarcharCoercion, Expression filter, Map<Symbol, Integer> layout, boolean dynamicFilter)
    {
        // Compact the layout to consecutive indices (0, 1, 2, ...). The compiled filter uses these
        // compact indices to access blocks from the InputChannelsSourcePage, which translates
        // compact index back to the original page channel. This must be done before compilation
        // because operators like GREATER_THAN reorder arguments (e.g., to LESS_THAN with swapped args),
        // and the compiled filter must use indices consistent with the InputChannelsSourcePage.
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(filter, layout);
        Map<Symbol, Integer> compactLayout = result.compactLayout();
        InputChannels inputChannels = result.inputChannels();

        if (dynamicFilter && filter instanceof In in) {
            Optional<InSetDynamicFilterGenerator> generator = InSetDynamicFilterGenerator.tryCreate(in, compactLayout, metadata, charVarcharCoercion, functionManager, plannerContext.getTypeOperators());
            if (generator.isPresent()) {
                return Optional.of(compileInSetDynamicFilter(generator.get(), inputChannels));
            }
        }

        Optional<Class<? extends ColumnarFilter>> filterClass;
        if (filterCache == null) {
            filterClass = generateFilterInternal(charVarcharCoercion, filter, compactLayout);
        }
        else {
            try {
                filterClass = filterCache.get(new CacheKey(filter, charVarcharCoercion), () -> generateFilterInternal(charVarcharCoercion, filter, compactLayout));
            }
            catch (ExecutionException e) {
                throw new UncheckedExecutionException(e);
            }
        }

        if (filterClass.isEmpty()) {
            return Optional.empty();
        }
        // resolved once: the supplier runs per split, and getConstructor scans the members
        // and copies the Constructor on every call
        MethodHandle constructor = filterConstructor(filterClass.get(), InputChannels.class);
        return Optional.of(() -> {
            try {
                return (ColumnarFilter) constructor.invoke(inputChannels);
            }
            catch (Throwable throwable) {
                throw new TrinoException(COMPILER_ERROR, throwable);
            }
        });
    }

    // The dynamic filter IN generated for the distinct non-null values of a discrete set, without an IN expression
    // to hold them. Returns empty when the values are not eligible for the dynamic filter IN, in which case
    // the caller has to generate the filter from the IN expression.
    public Optional<Supplier<ColumnarFilter>> generateInSetDynamicFilter(CharVarcharCoercion charVarcharCoercion, Reference reference, List<Object> distinctNonNullValues, Map<Symbol, Integer> layout)
    {
        // an IN over a reference reads the same channel as the reference alone
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(reference, layout);
        Optional<InSetDynamicFilterGenerator> generator = InSetDynamicFilterGenerator.tryCreate(reference, distinctNonNullValues, result.compactLayout(), metadata, charVarcharCoercion, functionManager, plannerContext.getTypeOperators());
        return generator.map(inSetGenerator -> compileInSetDynamicFilter(inSetGenerator, result.inputChannels()));
    }

    // Caches the value-independent IN filter class per (value type, set class) and binds the value set
    // for the current filter. The generator decides eligibility; this only handles reuse and instantiation.
    private Supplier<ColumnarFilter> compileInSetDynamicFilter(InSetDynamicFilterGenerator generator, InputChannels inputChannels)
    {
        Class<?> setClass = generator.setClass();
        Class<? extends ColumnarFilter> clazz;
        try {
            clazz = inSetDynamicFilterCache.get(new InSetDynamicFilterKey(generator.valueType(), setClass), generator::generateColumnarFilter);
        }
        catch (ExecutionException e) {
            throw new UncheckedExecutionException(e);
        }
        Set<?> valueSet = generator.valueSet();
        MethodHandle constructor = filterConstructor(clazz, InputChannels.class, setClass);
        return () -> {
            try {
                return (ColumnarFilter) constructor.invoke(inputChannels, valueSet);
            }
            catch (Throwable throwable) {
                throw new TrinoException(COMPILER_ERROR, throwable);
            }
        };
    }

    private static MethodHandle filterConstructor(Class<? extends ColumnarFilter> filterClass, Class<?>... parameterTypes)
    {
        return constructorMethodHandle(COMPILER_ERROR, filterClass, parameterTypes);
    }

    private record InSetDynamicFilterKey(Type valueType, Class<?> setClass) {}

    private record CacheKey(Expression expression, CharVarcharCoercion charVarcharCoercion) {}

    private Optional<Class<? extends ColumnarFilter>> generateFilterInternal(CharVarcharCoercion charVarcharCoercion, Expression filter, Map<Symbol, Integer> layout)
    {
        try {
            return switch (filter) {
                case Call call -> {
                    if (isNotExpression(call)) {
                        // "not(is_null(reference))" is handled explicitly as it is easy.
                        // more generic cases like "not(equal(reference, constant))" are not handled yet
                        if (call.arguments().getFirst() instanceof IsNull isNull) {
                            yield Optional.of(createIsNotNullColumnarFilter(isNull));
                        }
                        if (call.arguments().getFirst() instanceof Reference reference && reference.type().equals(BOOLEAN)) {
                            yield Optional.of(BooleanColumnarFilter.Negated.class);
                        }
                        yield Optional.empty();
                    }
                    yield Optional.of(new CallColumnarFilterGenerator(call.function(), call.arguments(), layout, functionManager).generateColumnarFilter(filterTemplates, call));
                }
                case IsNull isNull -> Optional.of(createIsNullColumnarFilter(isNull));
                case In in -> Optional.of(new InColumnarFilterGenerator(in, layout, metadata, charVarcharCoercion, functionManager, plannerContext.getTypeOperators()).generateColumnarFilter(filterTemplates, in));
                case Reference reference when reference.type().equals(BOOLEAN) -> Optional.of(BooleanColumnarFilter.class);
                default -> Optional.empty();
            };
        }
        catch (Throwable t) {
            if (t instanceof UnsupportedOperationException || t.getCause() instanceof UnsupportedOperationException) {
                log.debug("Unsupported filter for columnar evaluation %s, %s", filter, t);
            }
            else {
                log.warn("Failed to compile filter %s for columnar evaluation, %s", filter, t);
            }
            return Optional.empty();
        }
    }

    static FieldDefinition generateGetInputChannels(ClassDefinition classDefinition)
    {
        FieldDefinition inputChannelsField = classDefinition.declareField(a(PRIVATE, FINAL), "inputChannels", InputChannels.class);

        MethodDefinition getInputChannelsMethod = classDefinition.declareMethod(a(PUBLIC), "getInputChannels", type(InputChannels.class));
        getInputChannelsMethod.getBody()
                .append(getInputChannelsMethod.getThis().getField(inputChannelsField))
                .retObject();

        return inputChannelsField;
    }

    static Class<? extends ColumnarFilter> createClassInstance(ClassTemplateCache<ColumnarFilter> templates, Expression filter, Function<CallSiteBinder, ClassDefinition> generator)
    {
        return wrapCompilation(() -> templates.defineClass(filter, ImmutableList.of(), generator));
    }

    // for a filter the caller already knows can never serve as a template, like an IN list,
    // so the template key's structural traversal and expression copy are skipped entirely
    static Class<? extends ColumnarFilter> createClassInstanceWithoutTemplate(ClassTemplateCache<ColumnarFilter> templates, Expression filter, Function<CallSiteBinder, ClassDefinition> generator)
    {
        return wrapCompilation(() -> templates.defineClassWithoutTemplate(filter, ImmutableList.of(), generator));
    }

    // for generated classes that are already shared across constant values, like the
    // dynamic filter IN class, which receives its value set as a constructor argument
    static Class<? extends ColumnarFilter> createClassInstanceDirect(CallSiteBinder binder, ClassDefinition classDefinition)
    {
        return wrapCompilation(() -> defineHiddenClass(classDefinition, ColumnarFilter.class, binder.getClassData()));
    }

    private static Class<? extends ColumnarFilter> wrapCompilation(Supplier<Class<? extends ColumnarFilter>> compilation)
    {
        try {
            return compilation.get();
        }
        catch (Exception e) {
            throw handleCompilationError(e);
        }
    }

    private static TrinoException handleCompilationError(Exception e)
    {
        if (isCompilerLimitExceeded(e)) {
            return new TrinoException(
                    QUERY_EXCEEDED_COMPILER_LIMIT,
                    "Query exceeded maximum filters. Please reduce the number of filters referenced and re-run the query.",
                    e);
        }
        return new TrinoException(COMPILER_ERROR, e.getCause());
    }

    // Declares one set of variables per distinct input channel referenced by the expressions:
    //   block_N              the raw Block from the page
    //   valueBlock_N         block_N.getUnderlyingValueBlock(), hoisted once per page
    //   underlyingPosition_N position within valueBlock_N, assigned per row by setUnderlyingPositions
    static void declareInputVariables(List<? extends Expression> expressions, Map<Symbol, Integer> layout, Parameter page, Scope scope, BytecodeBlock body)
    {
        Set<Integer> seen = new HashSet<>(); // There may be multiple References on the same input channel
        for (Expression expression : expressions) {
            if (!(expression instanceof Reference reference)) {
                continue;
            }
            Integer field = layout.get(Symbol.from(reference));
            checkState(field != null, "Reference not in layout: %s", reference.name());
            if (!seen.add(field)) {
                continue;
            }
            Variable rawBlock = scope.declareVariable(
                    "block_" + field,
                    body,
                    page.invoke(
                            "getBlock",
                            Block.class,
                            constantInt(field)));
            scope.declareVariable(
                    "valueBlock_" + field,
                    body,
                    rawBlock.invoke("getUnderlyingValueBlock", ValueBlock.class));
            scope.declareVariable(int.class, "underlyingPosition_" + field);
        }
    }

    // Sets underlyingPosition_N for every distinct referenced channel with an inlined dispatch:
    //   if (block_N instanceof ValueBlock) underlyingPosition_N = position;
    //   else if (block_N instanceof DictionaryBlock) underlyingPosition_N = ((DictionaryBlock) block_N).getId(position);
    //   else underlyingPosition_N = 0; // RunLengthEncodedBlock
    static BytecodeBlock setUnderlyingPositions(List<? extends Expression> expressions, Map<Symbol, Integer> layout, Scope scope, Variable position)
    {
        BytecodeBlock block = new BytecodeBlock();
        Set<Integer> seen = new HashSet<>();
        for (Expression expression : expressions) {
            if (!(expression instanceof Reference reference)) {
                continue;
            }
            Integer field = layout.get(Symbol.from(reference));
            checkState(field != null, "Reference not in layout: %s", reference.name());
            if (!seen.add(field)) {
                continue;
            }
            Variable rawBlock = scope.getVariable("block_" + field);
            Variable underlyingPosition = scope.getVariable("underlyingPosition_" + field);
            block.append(new IfStatement()
                    .condition(rawBlock.instanceOf(ValueBlock.class))
                    .ifTrue(underlyingPosition.set(position))
                    .ifFalse(new IfStatement()
                            .condition(rawBlock.instanceOf(DictionaryBlock.class))
                            .ifTrue(underlyingPosition.set(rawBlock.cast(DictionaryBlock.class).invoke("getId", int.class, position)))
                            .ifFalse(underlyingPosition.set(constantInt(0)))));
        }
        return block;
    }

    static BytecodeExpression generateBlockMayHaveNull(List<? extends Expression> expressions, Map<Symbol, Integer> layout, Scope scope)
    {
        return generateBlockMayHaveNull(expressions, layout, nCopies(expressions.size(), false), scope);
    }

    static BytecodeExpression generateBlockMayHaveNull(List<? extends Expression> expressions, Map<Symbol, Integer> layout, List<Boolean> isNullableArgument, Scope scope)
    {
        checkArgument(
                expressions.size() == isNullableArgument.size(),
                "expressions size %s does not match isNullableArgument size %s",
                expressions.size(),
                isNullableArgument.size());
        BytecodeExpression mayHaveNull = constantFalse();
        for (int i = 0; i < expressions.size(); i++) {
            Expression expression = expressions.get(i);
            // Function with nullable argument should get adapted to a MethodHandle which returns false on NULL, so explicit isNull check isn't needed
            if (expression instanceof Reference reference && !isNullableArgument.get(i)) {
                Integer field = layout.get(Symbol.from(reference));
                checkState(field != null, "Reference not in layout: %s", reference.name());
                mayHaveNull = BytecodeExpressions.or(
                        mayHaveNull,
                        scope.getVariable("block_" + field).invoke("mayHaveNull", boolean.class));
            }
        }
        return mayHaveNull;
    }

    static BytecodeExpression generateBlockPositionNotNull(List<? extends Expression> expressions, Map<Symbol, Integer> layout, Scope scope, Variable position)
    {
        return generateBlockPositionNotNull(expressions, layout, nCopies(expressions.size(), false), scope, position);
    }

    static BytecodeExpression generateBlockPositionNotNull(List<? extends Expression> expressions, Map<Symbol, Integer> layout, List<Boolean> isNullableArgument, Scope scope, Variable position)
    {
        checkArgument(
                expressions.size() == isNullableArgument.size(),
                "expressions size %s does not match isNullableArgument size %s",
                expressions.size(),
                isNullableArgument.size());
        BytecodeExpression isNotNull = constantTrue();
        for (int i = 0; i < expressions.size(); i++) {
            Expression expression = expressions.get(i);
            // Function with nullable argument should get adapted to a MethodHandle which returns false on NULL, so explicit isNull check isn't needed
            if (expression instanceof Reference reference && !isNullableArgument.get(i)) {
                Integer field = layout.get(Symbol.from(reference));
                checkState(field != null, "Reference not in layout: %s", reference.name());
                Variable valueBlock = scope.getVariable("valueBlock_" + field);
                Variable underlyingPosition = scope.getVariable("underlyingPosition_" + field);
                isNotNull = BytecodeExpressions.and(
                        isNotNull,
                        BytecodeExpressions.not(valueBlock.invoke("isNull", boolean.class, underlyingPosition)));
            }
        }
        return isNotNull;
    }

    static BytecodeBlock updateOutputPositions(Variable result, Variable position, Parameter outputPositions, Variable outputPositionsCount)
    {
        return new BytecodeBlock()
                .append(outputPositions.setElement(outputPositionsCount, position))
                .append(outputPositionsCount.set(
                        add(outputPositionsCount, inlineIf(result, constantInt(1), constantInt(0)))));
    }
}
