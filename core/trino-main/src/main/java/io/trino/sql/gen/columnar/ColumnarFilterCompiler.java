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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CompilationReport;
import io.airlift.classfile.CompiledUnit;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.log.Logger;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageFieldsToInputParametersRewriter;
import io.trino.simd.SimdSupport;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.ClassTemplateCache.Bindings;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.airlift.classfile.CompilationWarning.Category.HUGE_METHOD;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.simd.SimdCapability.COMPRESS_POSITIONS;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.gen.CanonicalReferences.canonicalizeLayout;
import static io.trino.sql.gen.CanonicalReferences.canonicalizeReferences;
import static io.trino.sql.gen.columnar.EmptyVarcharColumnarFilter.isEmptyVarcharComparison;
import static io.trino.sql.gen.columnar.FilterEvaluator.isBooleanReferenceOrFalse;
import static io.trino.sql.gen.columnar.FilterEvaluator.isNotExpression;
import static io.trino.sql.gen.columnar.IsNotNullColumnarFilter.createIsNotNullColumnarFilter;
import static io.trino.sql.gen.columnar.IsNullColumnarFilter.createIsNullColumnarFilter;
import static io.trino.sql.gen.columnar.VectorizedColumnarFilter.createVectorizedFilter;
import static io.trino.util.CompilerUtils.compileHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClassUnit;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public class ColumnarFilterCompiler
{
    private static final Logger log = Logger.get(ColumnarFilterCompiler.class);
    private static final Set<String> EXPECTED_FILTER_METHODS = ImmutableSet.of(
            "<init>",
            "getInputChannels",
            "filterPositionsRange",
            "filterPositionsRangeFlatNonNull",
            "filterPositionsRangeFlatNullable",
            "filterPositionsRangeMappedNonNull",
            "filterPositionsRangeMappedNullable",
            "filterPositionsList",
            "filterPositionsListFlatNonNull",
            "filterPositionsListFlatNullable",
            "filterPositionsListMappedNonNull",
            "filterPositionsListMappedNullable",
            "toString");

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
    private final boolean vectorizedFilters;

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
        vectorizedFilters = false;
    }

    private ColumnarFilterCompiler(ColumnarFilterCompiler compiler, boolean vectorizedFilters)
    {
        this.plannerContext = compiler.plannerContext;
        this.functionManager = compiler.functionManager;
        this.metadata = compiler.metadata;
        this.filterCache = compiler.filterCache;
        this.filterCacheStats = compiler.filterCacheStats;
        this.inSetDynamicFilterCache = compiler.inSetDynamicFilterCache;
        this.filterTemplates = compiler.filterTemplates;
        this.vectorizedFilters = vectorizedFilters;
    }

    /**
     * Returns a compiler that shares the caches of this one and uses vectorized loops for the filters that have them, if the hardware supports it.
     */
    public ColumnarFilterCompiler withVectorizedFilters(SimdSupport simdSupport)
    {
        return new ColumnarFilterCompiler(this, simdSupport.supports(COMPRESS_POSITIONS));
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

    // dynamicFilter=true keeps large IN value lists out of filterCache. A positive IN that is eligible for
    // InSetDynamicFilterGenerator uses a separate per-type class, and a negated IN is compiled without being cached.
    public Optional<Supplier<ColumnarFilter>> generateFilter(CharVarcharCoercion charVarcharCoercion, Expression filter, Map<Symbol, Integer> layout, boolean dynamicFilter)
    {
        // Compact the layout to consecutive indices (0, 1, 2, ...). The compiled filter uses these
        // compact indices to access blocks from the InputChannelsSourcePage, which translates
        // compact index back to the original page channel. This must be done before compilation
        // because operators like GREATER_THAN reorder arguments (e.g., to LESS_THAN with swapped args),
        // and the compiled filter must use indices consistent with the InputChannelsSourcePage.
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(filter, layout);
        // The references are named by compact index, so filters over different symbols share a class
        Expression canonicalFilter = canonicalizeReferences(filter, result.compactLayout());
        Map<Symbol, Integer> compactLayout = canonicalizeLayout(result.compactLayout());
        InputChannels inputChannels = result.inputChannels();

        if (dynamicFilter && canonicalFilter instanceof In in) {
            Optional<InSetDynamicFilterGenerator> generator = InSetDynamicFilterGenerator.tryCreate(in, compactLayout, metadata, charVarcharCoercion, functionManager, plannerContext.getTypeOperators());
            if (generator.isPresent()) {
                return Optional.of(compileInSetDynamicFilter(generator.get(), inputChannels));
            }
        }

        Optional<Class<? extends ColumnarFilter>> filterClass;
        if (filterCache == null || (dynamicFilter && canonicalFilter instanceof Call call && isNotExpression(call) && call.arguments().getFirst() instanceof In)) {
            filterClass = generateFilterInternal(charVarcharCoercion, canonicalFilter, compactLayout);
        }
        else {
            try {
                filterClass = filterCache.get(new CacheKey(canonicalFilter, charVarcharCoercion), () -> generateFilterInternal(charVarcharCoercion, canonicalFilter, compactLayout));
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
        Supplier<ColumnarFilter> columnarFilter = () -> {
            try {
                return (ColumnarFilter) constructor.invoke(inputChannels);
            }
            catch (Throwable throwable) {
                throw new TrinoException(COMPILER_ERROR, throwable);
            }
        };
        if (vectorizedFilters) {
            return createVectorizedFilter(filter, columnarFilter).or(() -> Optional.of(columnarFilter));
        }
        return Optional.of(columnarFilter);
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
            boolean negated = filter instanceof Call call && isNotExpression(call);
            Expression operand = negated ? ((Call) filter).arguments().getFirst() : filter;
            // Generators receive the whole filter as the template key, so a negated filter never shares a template with its argument
            return switch (operand) {
                case Call call when isEmptyVarcharComparison(call) -> Optional.of(negated ? EmptyVarcharColumnarFilter.Negated.class : EmptyVarcharColumnarFilter.class);
                case Call call when !isNotExpression(call) -> Optional.of(new CallColumnarFilterGenerator(call, negated, layout, functionManager).generateColumnarFilter(filterTemplates, filter));
                case IsNull isNull -> Optional.of(negated ? createIsNotNullColumnarFilter(isNull) : createIsNullColumnarFilter(isNull));
                // a lower and an upper bound on one column, paired by SameColumnRange.fuseTerms, run as one kernel
                // The kernel has no negated form, because FilterEvaluator turns NOT over an AND into an OR of negated terms
                case Logical logical when !negated && SameColumnRange.matchFusedRange(logical) instanceof SameColumnRange.Range range -> Optional.of(new RangeColumnarFilterGenerator(range, layout).generateColumnarFilter(filterTemplates, filter));
                case In in -> Optional.of(new InColumnarFilterGenerator(in, negated, layout, metadata, charVarcharCoercion, functionManager, plannerContext.getTypeOperators()).generateColumnarFilter(filterTemplates, filter));
                case Coalesce coalesce when negated && isBooleanReferenceOrFalse(coalesce) -> Optional.of(BooleanColumnarFilter.NotTrue.class);
                case Reference reference when reference.type().equals(BOOLEAN) -> Optional.of(negated ? BooleanColumnarFilter.Negated.class : BooleanColumnarFilter.class);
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
        FieldDefinition inputChannelsField = classDefinition.field("inputChannels", InputChannels.class)
                .access(PRIVATE, FINAL)
                .build();

        MethodDefinition getInputChannelsMethod = classDefinition.method("getInputChannels", InputChannels.class)
                .access(PUBLIC);
        getInputChannelsMethod.body()
                .ret(getInputChannelsMethod.thisVariable().getField(inputChannelsField));

        return inputChannelsField;
    }

    static Class<? extends ColumnarFilter> createClassInstance(
            ClassTemplateCache<ColumnarFilter> templates,
            Expression filter,
            BiFunction<Expression, Bindings, ClassDefinition> generator)
    {
        return wrapCompilation(() -> templates.defineClass(filter, ImmutableList.of(), generator, ColumnarFilterCompiler::validateFilterUnit));
    }

    // for a filter the caller already knows can never serve as a template, like an IN list,
    // so the template key's structural traversal and expression copy are skipped entirely
    static Class<? extends ColumnarFilter> createClassInstanceWithoutTemplate(
            ClassTemplateCache<ColumnarFilter> templates,
            Expression filter,
            BiFunction<Expression, Bindings, ClassDefinition> generator)
    {
        return wrapCompilation(() -> templates.defineClassWithoutTemplate(filter, ImmutableList.of(), generator, ColumnarFilterCompiler::validateFilterUnit));
    }

    // for generated classes that are already shared across constant values, like the
    // dynamic filter IN class, which receives its value set as a constructor argument
    static Class<? extends ColumnarFilter> createClassInstanceDirect(ClassDefinition classDefinition)
    {
        return wrapCompilation(() -> {
            CompiledUnit unit = compileHiddenClassUnit(classDefinition.build());
            validateFilterUnit(unit);
            return defineHiddenClassUnit(unit, ColumnarFilter.class);
        });
    }

    // Fall back to row-wise evaluation when a filter method is too large to JIT compile
    // without splitting into out-of-line helpers or sharding across auxiliary classes
    private static void validateFilterUnit(CompiledUnit unit)
    {
        CompilationReport report = unit.report();
        if (report.classes().size() > 1
                || report.warnings().stream().anyMatch(warning -> warning.category() == HUGE_METHOD)
                || report.classes().getFirst().methods().stream().anyMatch(method -> !EXPECTED_FILTER_METHODS.contains(method.name()))) {
            throw new FilterMethodTooLargeException();
        }
    }

    private static Class<? extends ColumnarFilter> wrapCompilation(Supplier<Class<? extends ColumnarFilter>> compilation)
    {
        try {
            return compilation.get();
        }
        catch (FilterMethodTooLargeException e) {
            throw e;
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
                    "The filter expression is too large or complex",
                    e);
        }
        return new TrinoException(COMPILER_ERROR, e);
    }
}
