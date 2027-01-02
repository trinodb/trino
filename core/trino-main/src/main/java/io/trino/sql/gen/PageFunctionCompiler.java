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
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.CoalescePageProjection;
import io.trino.operator.project.ColumnarScalarFunctionPageProjection;
import io.trino.operator.project.ColumnarScalarFunctionPageProjection.Argument;
import io.trino.operator.project.ConstantPageProjection;
import io.trino.operator.project.GeneratedPageProjection;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.InputPageProjection;
import io.trino.operator.project.IsNullPageProjection;
import io.trino.operator.project.PageFieldsToInputParametersRewriter;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.PageProjectionGroup;
import io.trino.operator.project.RowConstructorPageProjection;
import io.trino.operator.project.RowFieldPageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.tile.FunctionKernelCompiler;
import io.trino.sql.gen.tile.TilePageProjection;
import io.trino.sql.gen.tile.TileProgram;
import io.trino.sql.gen.variant.ShreddedVariantPageProjection;
import io.trino.sql.gen.variant.ShreddedVariantPlans;
import io.trino.sql.gen.variant.VariantPaths;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IrUtils.FieldPath;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static com.google.common.base.Throwables.throwIfInstanceOf;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newArray;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.project.DictionaryAwarePageProjection.makeDictionaryAware;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.gen.CanonicalReferences.canonicalizeLayout;
import static io.trino.sql.gen.CanonicalReferences.canonicalizeReferences;
import static io.trino.sql.gen.LambdaBytecodeGenerator.generateMethodsForLambda;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.sql.gen.tile.TileProjectionGroup.compileTileProjectionGroups;
import static io.trino.sql.gen.variant.VariantPaths.extractVariantPaths;
import static io.trino.sql.ir.IrUtils.collectFieldPath;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public class PageFunctionCompiler
{
    @VisibleForTesting
    public static final int INTERRUPT_CHECK_INTERVAL = 1024;

    private final FunctionManager functionManager;
    private final Metadata metadata;
    private final TypeManager typeManager;

    private record CompiledProjection(MethodHandle constructor, boolean deterministic) {}

    private record ProjectionArguments(InputChannels inputChannels, List<Argument> arguments) {}

    private record CacheKey(Expression expression, CharVarcharCoercion charVarcharCoercion) {}

    private final NonEvictableCache<CacheKey, CompiledProjection> projectionCache;
    private final NonEvictableCache<CacheKey, Class<? extends PageFilter>> filterCache;

    // Templates cache compiled units keyed on the expression structure with constant values
    // stripped: structurally identical expressions with different literals share one
    // compiled template
    private final ClassTemplateCache<PageProjectionWork> projectionTemplates;
    private final ClassTemplateCache<PageFilter> filterTemplates;

    private final FunctionKernelCompiler functionKernelCompiler;

    private final CacheStatsMBean projectionCacheStats;
    private final CacheStatsMBean filterCacheStats;

    @Inject
    public PageFunctionCompiler(FunctionManager functionManager, Metadata metadata, TypeManager typeManager, CompilerConfig config)
    {
        this(functionManager, metadata, typeManager, config.getExpressionCacheSize());
    }

    public PageFunctionCompiler(FunctionManager functionManager, Metadata metadata, TypeManager typeManager, int expressionCacheSize)
    {
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");

        projectionTemplates = new ClassTemplateCache<>(PageProjectionWork.class, expressionCacheSize);
        filterTemplates = new ClassTemplateCache<>(PageFilter.class, expressionCacheSize);
        functionKernelCompiler = new FunctionKernelCompiler(functionManager, expressionCacheSize);

        if (expressionCacheSize > 0) {
            projectionCache = buildNonEvictableCache(
                    CacheBuilder.newBuilder()
                            .recordStats()
                            .maximumSize(expressionCacheSize));
            projectionCacheStats = new CacheStatsMBean(projectionCache);
        }
        else {
            projectionCache = null;
            projectionCacheStats = null;
        }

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
    }

    @Nullable
    @Managed
    @Nested
    public CacheStatsMBean getProjectionCache()
    {
        return projectionCacheStats;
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
    public CacheStatsMBean getProjectionTemplateCache()
    {
        return projectionTemplates.getStats();
    }

    @Nullable
    @Managed
    @Nested
    public CacheStatsMBean getFilterTemplateCache()
    {
        return filterTemplates.getStats();
    }

    @Nullable
    @Managed
    @Nested
    public CacheStatsMBean getFunctionKernelCache()
    {
        return functionKernelCompiler.getStats();
    }

    public Supplier<PageProjection> compileProjection(Expression projection, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        return compileProjection(projection, layout, charVarcharCoercion, classNameSuffix, true);
    }

    public Supplier<PageProjection> compileProjection(Expression projection, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix, boolean columnarProjectionEnabled)
    {
        return compileProjection(projection, layout, charVarcharCoercion, classNameSuffix, columnarProjectionEnabled, false);
    }

    public Supplier<PageProjection> compileProjection(
            Expression projection,
            Map<Symbol, Integer> layout,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix,
            boolean columnarProjectionEnabled,
            boolean vectorizedExpressionsEnabled)
    {
        requireNonNull(projection, "projection is null");

        if (columnarProjectionEnabled && !(projection instanceof Reference) && !(projection instanceof Constant)) {
            Optional<Supplier<PageProjection>> shreddedVariantProjection = compileShreddedVariantProjection(projection, layout, charVarcharCoercion, classNameSuffix, vectorizedExpressionsEnabled);
            if (shreddedVariantProjection.isPresent()) {
                return shreddedVariantProjection.get();
            }
        }
        return compileDirectProjection(projection, layout, charVarcharCoercion, classNameSuffix, columnarProjectionEnabled, vectorizedExpressionsEnabled);
    }

    // Compiles the expression without looking for fields of shredded variants.
    private Supplier<PageProjection> compileDirectProjection(
            Expression projection,
            Map<Symbol, Integer> layout,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix,
            boolean columnarProjectionEnabled,
            boolean vectorizedExpressionsEnabled)
    {
        if (projection instanceof Reference reference) {
            Integer channel = layout.get(Symbol.from(reference));
            if (channel != null) {
                InputPageProjection projectionFunction = new InputPageProjection(channel);
                return () -> projectionFunction;
            }
        }

        if (projection instanceof Constant constant) {
            ConstantPageProjection projectionFunction = new ConstantPageProjection(constant.value(), constant.type());
            return () -> projectionFunction;
        }

        if (columnarProjectionEnabled && projection instanceof FieldReference fieldReference) {
            Optional<Supplier<PageProjection>> rowFieldProjection = compileRowFieldProjection(fieldReference, layout);
            if (rowFieldProjection.isPresent()) {
                return rowFieldProjection.get();
            }
        }

        if (columnarProjectionEnabled && projection instanceof Row row) {
            Optional<ProjectionArguments> projectionArguments = createProjectionArguments(row.items(), layout);
            if (projectionArguments.isPresent()) {
                ProjectionArguments arguments = projectionArguments.orElseThrow();
                return () -> new RowConstructorPageProjection(
                        row,
                        arguments.inputChannels(),
                        arguments.arguments());
            }
        }

        if (columnarProjectionEnabled && projection instanceof Call call) {
            Optional<Supplier<PageProjection>> columnarProjection = compileColumnarProjection(call, call.function(), call.arguments(), layout);
            if (columnarProjection.isPresent()) {
                return columnarProjection.get();
            }
        }

        if (columnarProjectionEnabled && projection instanceof Cast cast) {
            Optional<Supplier<PageProjection>> castProjection = compileCastProjection(cast, layout, charVarcharCoercion, classNameSuffix, vectorizedExpressionsEnabled);
            if (castProjection.isPresent()) {
                return castProjection.get();
            }
        }

        if (columnarProjectionEnabled && projection instanceof Coalesce coalesce) {
            Optional<Supplier<PageProjection>> columnarCoalesce = compileColumnarCoalesceProjection(coalesce, layout);
            if (columnarCoalesce.isPresent()) {
                return columnarCoalesce.get();
            }
        }

        if (columnarProjectionEnabled && projection instanceof IsNull isNull) {
            Optional<Supplier<PageProjection>> columnarIsNull = compileColumnarIsNullProjection(isNull, layout);
            if (columnarIsNull.isPresent()) {
                return columnarIsNull.get();
            }
        }

        if (columnarProjectionEnabled && vectorizedExpressionsEnabled) {
            Optional<Supplier<PageProjection>> tileProjection = compileTileProjection(projection, layout, charVarcharCoercion, classNameSuffix);
            if (tileProjection.isPresent()) {
                return tileProjection.get();
            }
        }

        // The references are named by compact index, so projections over different symbols share a class
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(projection, layout);
        Expression canonicalProjection = canonicalizeReferences(projection, result.compactLayout());
        Map<Symbol, Integer> canonicalLayout = canonicalizeLayout(result.compactLayout());

        CompiledProjection compiled;
        try {
            if (projectionCache == null) {
                compiled = compileProjectionClass(canonicalProjection, canonicalLayout, charVarcharCoercion, classNameSuffix);
            }
            else {
                compiled = projectionCache.get(new CacheKey(canonicalProjection, charVarcharCoercion), () -> compileProjectionClass(canonicalProjection, canonicalLayout, charVarcharCoercion, Optional.empty()));
            }
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw e;
        }
        catch (ExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new UncheckedExecutionException(e);
        }

        MethodHandle constructor = compiled.constructor();
        boolean deterministic = compiled.deterministic();
        // Always use the InputChannels of the caller's layout
        return () -> new GeneratedPageProjection(projection, deterministic, result.inputChannels(), constructor);
    }

    private Optional<Supplier<PageProjection>> compileShreddedVariantProjection(
            Expression projection,
            Map<Symbol, Integer> layout,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix,
            boolean vectorizedExpressionsEnabled)
    {
        Optional<VariantPaths> variantPaths = extractVariantPaths(projection, layout);
        if (variantPaths.isEmpty()) {
            return Optional.empty();
        }

        VariantPaths paths = variantPaths.orElseThrow();
        // Often every page is shredded, so the original projection is compiled when a page first needs it, once for all drivers
        Supplier<Supplier<PageProjection>> originalProjection = Suppliers.memoize(() ->
                compileDirectProjection(projection, paths.layout(), charVarcharCoercion, classNameSuffix, true, vectorizedExpressionsEnabled));
        ShreddedVariantPlans<PageProjection> plans = new ShreddedVariantPlans<>(paths, types -> {
            Expression rewritten = paths.rewrite(types, metadata, typeManager, charVarcharCoercion);
            Supplier<PageProjection> shreddedProjection = compileDirectProjection(rewritten, paths.rewrittenLayout(types), charVarcharCoercion, classNameSuffix, true, vectorizedExpressionsEnabled);
            // The page processor only sees the variant, so the encoding of its shredded columns must be handled here
            return () -> makeDictionaryAware(shreddedProjection.get(), _ -> randomDictionaryId());
        });
        return Optional.of(() -> new ShreddedVariantPageProjection(projection, () -> originalProjection.get().get(), plans));
    }

    private Optional<Supplier<PageProjection>> compileCastProjection(
            Cast cast,
            Map<Symbol, Integer> layout,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix,
            boolean vectorizedExpressionsEnabled)
    {
        Expression source = cast.expression();
        if (source instanceof Constant constant && (constant.value() == null || cast.kind() == Cast.Kind.REINTERPRET)) {
            ConstantPageProjection projectionFunction = new ConstantPageProjection(constant.value(), cast.type());
            return Optional.of(() -> projectionFunction);
        }

        if (cast.kind() == Cast.Kind.REINTERPRET) {
            return Optional.of(compileDirectProjection(source, layout, charVarcharCoercion, classNameSuffix, true, vectorizedExpressionsEnabled));
        }

        ResolvedFunction coercion = metadata.getCoercion(charVarcharCoercion, source.type(), cast.type());
        return compileColumnarProjection(cast, coercion, ImmutableList.of(source), layout);
    }

    /// Compiles the groups of projections that are evaluated together because they share work. The other projections are in no group.
    public List<Supplier<PageProjectionGroup>> compileProjectionGroups(List<? extends Expression> projections, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion)
    {
        return compileTileProjectionGroups(
                projections,
                layout,
                functionKernelCompiler,
                cast -> metadata.getCoercion(charVarcharCoercion, cast.expression().type(), cast.type()));
    }

    private Optional<Supplier<PageProjection>> compileTileProjection(
            Expression projection,
            Map<Symbol, Integer> layout,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix)
    {
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(projection, layout);
        Optional<TileProgram> program = compileTileProgram(
                projection,
                result.compactLayout(),
                functionKernelCompiler,
                cast -> metadata.getCoercion(charVarcharCoercion, cast.expression().type(), cast.type()));
        if (program.isEmpty()) {
            return Optional.empty();
        }

        // Most queries evaluate every page in tiles, so the class is generated when a page first needs it, once for all drivers
        Supplier<Supplier<PageProjection>> generatedProjection = Suppliers.memoize(() ->
                compileProjection(projection, result.compactLayout(), charVarcharCoercion, classNameSuffix, false, false));
        return Optional.of(() -> new TilePageProjection(
                projection,
                program.orElseThrow(),
                result.inputChannels(),
                () -> generatedProjection.get().get()));
    }

    private Optional<Supplier<PageProjection>> compileColumnarProjection(
            Expression expression,
            ResolvedFunction function,
            List<Expression> expressionArguments,
            Map<Symbol, Integer> layout)
    {
        Optional<ProjectionArguments> projectionArguments = createProjectionArguments(expressionArguments, layout);
        if (projectionArguments.isEmpty()) {
            return Optional.empty();
        }

        Optional<ColumnarScalarFunction> implementation = functionManager.getColumnarScalarFunction(function);
        if (implementation.isEmpty()) {
            return Optional.empty();
        }

        ProjectionArguments arguments = projectionArguments.orElseThrow();
        boolean deterministic = isDeterministic(expression);
        return Optional.of(() -> new ColumnarScalarFunctionPageProjection(
                expression,
                deterministic,
                arguments.inputChannels(),
                arguments.arguments(),
                implementation.orElseThrow()));
    }

    private static Optional<Supplier<PageProjection>> compileColumnarCoalesceProjection(Coalesce coalesce, Map<Symbol, Integer> layout)
    {
        Optional<ProjectionArguments> projectionArguments = createProjectionArguments(coalesce.operands(), layout);
        if (projectionArguments.isEmpty()) {
            return Optional.empty();
        }
        ProjectionArguments arguments = projectionArguments.orElseThrow();
        return Optional.of(() -> new CoalescePageProjection(
                coalesce,
                arguments.inputChannels(),
                arguments.arguments()));
    }

    private static Optional<Supplier<PageProjection>> compileColumnarIsNullProjection(IsNull isNull, Map<Symbol, Integer> layout)
    {
        if (isNull.value() instanceof Reference reference) {
            Integer channel = layout.get(Symbol.from(reference));
            if (channel != null) {
                IsNullPageProjection projectionFunction = new IsNullPageProjection(isNull, channel);
                return Optional.of(() -> projectionFunction);
            }
        }
        else if (isNull.value() instanceof Constant constant) {
            ConstantPageProjection projectionFunction = new ConstantPageProjection(constant.value() == null, BOOLEAN);
            return Optional.of(() -> projectionFunction);
        }
        return Optional.empty();
    }

    private static Optional<ProjectionArguments> createProjectionArguments(List<Expression> expressions, Map<Symbol, Integer> layout)
    {
        List<Argument> arguments = new ArrayList<>(expressions.size());
        Map<Integer, Integer> inputChannels = new LinkedHashMap<>();
        for (Expression argument : expressions) {
            if (argument instanceof Reference reference) {
                Integer sourceChannel = layout.get(Symbol.from(reference));
                if (sourceChannel == null) {
                    return Optional.empty();
                }
                int inputChannel = inputChannels.computeIfAbsent(sourceChannel, _ -> inputChannels.size());
                arguments.add(Argument.input(inputChannel));
            }
            else if (argument instanceof Constant constant) {
                arguments.add(Argument.constant(constant.getValueAsBlock()));
            }
            else {
                return Optional.empty();
            }
        }
        return Optional.of(new ProjectionArguments(new InputChannels(ImmutableList.copyOf(inputChannels.keySet())), ImmutableList.copyOf(arguments)));
    }

    private static Optional<Supplier<PageProjection>> compileRowFieldProjection(FieldReference fieldReference, Map<Symbol, Integer> layout)
    {
        FieldPath path = collectFieldPath(fieldReference);
        if (!(path.base() instanceof Reference reference)) {
            return Optional.empty();
        }

        Integer inputChannel = layout.get(Symbol.from(reference));
        if (inputChannel == null) {
            return Optional.empty();
        }
        return Optional.of(() -> new RowFieldPageProjection(fieldReference, inputChannel, path.fields()));
    }

    private CompiledProjection compileProjectionClass(Expression projection, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(projection, layout);

        Class<? extends PageProjectionWork> pageProjectionWorkClass;
        try {
            pageProjectionWorkClass = projectionTemplates.defineClass(
                    projection,
                    ImmutableList.of(charVarcharCoercion),
                    (expression, bindings) -> definePageProjectWorkClass(
                            expression,
                            result.compactLayout(),
                            result.inputChannels(),
                            charVarcharCoercion,
                            classNameSuffix,
                            bindings));
        }
        catch (TrinoException e) {
            throw e;
        }
        catch (Exception e) {
            if (isCompilerLimitExceeded(e)) {
                throw new TrinoException(
                        QUERY_EXCEEDED_COMPILER_LIMIT,
                        "Failed to execute query; there may be too many columns used or expressions are too complex",
                        e);
            }
            throw new TrinoException(COMPILER_ERROR, e);
        }

        return new CompiledProjection(
                projectionWorkConstructor(pageProjectionWorkClass),
                isDeterministic(projection));
    }

    private static MethodHandle projectionWorkConstructor(Class<?> pageProjectionWorkClass)
    {
        return constructorMethodHandle(pageProjectionWorkClass, BlockBuilder.class, ConnectorSession.class, SourcePage.class, SelectedPositions.class);
    }

    private ClassDefinition definePageProjectWorkClass(
            Expression projection,
            Map<Symbol, Integer> compactLayout,
            InputChannels inputChannels,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("PageProjectionWork", classNameSuffix))
                .access(PUBLIC, FINAL)
                .addInterface(PageProjectionWork.class);

        FieldDefinition blockBuilderField = definition.field("blockBuilder", BlockBuilder.class).access(PRIVATE, FINAL).build();
        FieldDefinition sessionField = definition.field("session", ConnectorSession.class).access(PRIVATE, FINAL).build();
        FieldDefinition selectedPositionsField = definition.field("selectedPositions", SelectedPositions.class).access(PRIVATE, FINAL).build();
        FieldDefinition pageField = definition.field("page", SourcePage.class).access(PRIVATE, FINAL).build();

        Map<Integer, FieldDefinition> eagerBlockFields = new LinkedHashMap<>();
        Map<Integer, MethodDefinition> lazyBlockLoaders = new HashMap<>();
        for (int channel = 0; channel < inputChannels.size(); channel++) {
            if (inputChannels.isEagerlyLoaded(channel)) {
                eagerBlockFields.put(channel, definition.field("block_" + channel, Block.class).access(PRIVATE, FINAL).build());
            }
            else {
                FieldDefinition blockField = definition.field("block_" + channel, Block.class).access(PRIVATE).build();
                lazyBlockLoaders.put(channel, generateBlockLoader(definition, pageField, blockField, channel));
            }
        }

        CachedInstanceBinder cachedInstances = new CachedInstanceBinder(definition);
        Map<Lambda, MethodDefinition> compiledLambdas = generateMethodsForLambda(
                definition,
                cachedInstances,
                projection,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings);

        MethodDefinition evaluateMethod = generateEvaluateMethod(
                definition,
                cachedInstances,
                compiledLambdas,
                projection,
                compactLayout,
                inputChannels,
                eagerBlockFields,
                lazyBlockLoaders,
                charVarcharCoercion,
                templateBindings,
                blockBuilderField);

        generateProcessMethod(definition, blockBuilderField, sessionField, selectedPositionsField, evaluateMethod);

        // constructor
        Parameter blockBuilder = arg("blockBuilder", BlockBuilder.class);
        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter selectedPositions = arg("selectedPositions", SelectedPositions.class);

        MethodDefinition constructor = definition.constructor(blockBuilder, session, page, selectedPositions).access(PUBLIC);
        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();

        body.invokeSuperConstructor()
                .append(thisVariable.setField(blockBuilderField, blockBuilder))
                .append(thisVariable.setField(sessionField, session))
                .append(thisVariable.setField(selectedPositionsField, selectedPositions))
                .append(thisVariable.setField(pageField, page));

        eagerBlockFields.forEach((channel, field) ->
                body.append(thisVariable.setField(field, page.invoke("getBlock", Block.class, constantInt(channel)))));

        cachedInstances.generateInitializations(thisVariable, body);
        body.ret();

        return definition;
    }

    private static void generateProcessMethod(
            ClassDefinition definition,
            FieldDefinition blockBuilder,
            FieldDefinition session,
            FieldDefinition selectedPositions,
            MethodDefinition evaluateMethod)
    {
        MethodDefinition processPositionsMethod = generateProcessPositionsMethod(definition, session, selectedPositions, evaluateMethod);
        MethodDefinition processRangeMethod = generateProcessRangeMethod(definition, session, evaluateMethod);

        MethodDefinition method = definition.method("process", Block.class).access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        Variable from = body.declare("from", thisVariable.getField(selectedPositions).invoke("getOffset", int.class));
        Variable to = body.declare("to", from.add(thisVariable.getField(selectedPositions).invoke("size", int.class)));

        body.append(IfStatement.builder()
                        .condition(thisVariable.getField(selectedPositions).invoke("isList", boolean.class))
                        .then(thisVariable.invoke(processPositionsMethod, from, to))
                        .otherwise(thisVariable.invoke(processRangeMethod, from, to))
                        .build())
                .ret(thisVariable.getField(blockBuilder).invoke("build", Block.class));
    }

    private static MethodDefinition generateProcessPositionsMethod(
            ClassDefinition definition,
            FieldDefinition session,
            FieldDefinition selectedPositions,
            MethodDefinition evaluateMethod)
    {
        Parameter from = arg("from", int.class);
        Parameter to = arg("to", int.class);
        MethodDefinition method = definition.method("processPositions", void.class, from, to).access(PRIVATE);
        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        Variable positions = body.declare("positions", thisVariable.getField(selectedPositions).invoke("getPositions", int[].class));
        Variable index = body.declare(int.class, "index");
        appendInterruptibleLoop(
                body,
                "positions loop",
                index,
                from,
                to,
                () -> thisVariable.invoke(evaluateMethod, thisVariable.getField(session), positions.getElement(index)));
        body.ret();
        return method;
    }

    private static MethodDefinition generateProcessRangeMethod(
            ClassDefinition definition,
            FieldDefinition session,
            MethodDefinition evaluateMethod)
    {
        Parameter from = arg("from", int.class);
        Parameter to = arg("to", int.class);
        MethodDefinition method = definition.method("processRange", void.class, from, to).access(PRIVATE);
        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        Variable index = body.declare(int.class, "index");
        appendInterruptibleLoop(
                body,
                "range based loop",
                index,
                from,
                to,
                () -> thisVariable.invoke(evaluateMethod, thisVariable.getField(session), index));
        body.ret();
        return method;
    }

    private MethodDefinition generateEvaluateMethod(
            ClassDefinition definition,
            CachedInstanceBinder cachedInstances,
            Map<Lambda, MethodDefinition> compiledLambdas,
            Expression projection,
            Map<Symbol, Integer> compactLayout,
            InputChannels inputChannels,
            Map<Integer, FieldDefinition> eagerBlockFields,
            Map<Integer, MethodDefinition> lazyBlockLoaders,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings,
            FieldDefinition blockBuilder)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter position = arg("position", int.class);

        MethodDefinition method = definition.method("evaluate", void.class, session, position).access(PRIVATE);
        if (isClassDumpEnabled()) {
            method.comment("Projection: " + projection);
        }

        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();
        Variable wasNull = body.declare("wasNull", constantFalse());

        BiFunction<Reference, Variable, BytecodeExpression> referenceCompiler = fieldReferenceCompilerProjection(
                typeManager.getTypeOperators(),
                compactLayout,
                inputChannels,
                eagerBlockFields,
                lazyBlockLoaders,
                thisVariable,
                position);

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
                thisVariable,
                session);

        compiler.compileToBlock(body, projection, projection.type(), wasNull, thisVariable.getField(blockBuilder));
        body.ret();
        return method;
    }

    public Supplier<PageFilter> compileFilter(Expression filter, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        requireNonNull(filter, "filter is null");

        // The references are named by compact index, so filters over different symbols share a class
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(filter, layout);
        Expression canonicalFilter = canonicalizeReferences(filter, result.compactLayout());
        Map<Symbol, Integer> canonicalLayout = canonicalizeLayout(result.compactLayout());

        Class<? extends PageFilter> filterClass;
        try {
            if (filterCache == null) {
                filterClass = compileFilterClass(canonicalFilter, canonicalLayout, charVarcharCoercion, classNameSuffix);
            }
            else {
                filterClass = filterCache.get(new CacheKey(canonicalFilter, charVarcharCoercion), () -> compileFilterClass(canonicalFilter, canonicalLayout, charVarcharCoercion, Optional.empty()));
            }
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw e;
        }
        catch (ExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new UncheckedExecutionException(e);
        }

        // Always use the InputChannels of the caller's layout
        InputChannels inputChannels = result.inputChannels();
        // resolved once: the supplier runs per split, and getConstructor scans the members
        // and copies the Constructor on every call
        MethodHandle constructor = constructorMethodHandle(filterClass, InputChannels.class);
        return () -> {
            try {
                return (PageFilter) constructor.invoke(inputChannels);
            }
            catch (Throwable t) {
                throw new TrinoException(COMPILER_ERROR, t);
            }
        };
    }

    private Class<? extends PageFilter> compileFilterClass(Expression filter, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(filter, layout);

        try {
            return filterTemplates.defineClass(
                    filter,
                    ImmutableList.of(charVarcharCoercion),
                    (expression, bindings) -> defineFilterClass(expression, result.compactLayout(), charVarcharCoercion, classNameSuffix, bindings));
        }
        catch (TrinoException e) {
            throw e;
        }
        catch (Exception e) {
            if (isCompilerLimitExceeded(e)) {
                throw new TrinoException(
                        QUERY_EXCEEDED_COMPILER_LIMIT,
                        "The filter expression is too large or complex",
                        e);
            }
            throw new TrinoException(COMPILER_ERROR, filter.toString(), e.getCause() != null ? e.getCause() : e);
        }
    }

    private ClassDefinition defineFilterClass(
            Expression filter,
            Map<Symbol, Integer> compactLayout,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc(PageFilter.class.getSimpleName(), classNameSuffix))
                .access(PUBLIC, FINAL)
                .addInterface(PageFilter.class);

        CachedInstanceBinder cachedInstances = new CachedInstanceBinder(definition);

        FieldDefinition inputChannelsField = definition.field("inputChannels", InputChannels.class).access(PRIVATE, FINAL).build();
        FieldDefinition selectedPositionsField = definition.field("selectedPositions", boolean[].class).access(PRIVATE).build();

        Map<Lambda, MethodDefinition> compiledLambdas = generateMethodsForLambda(
                definition,
                cachedInstances,
                filter,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings);

        MethodDefinition filterRowMethod = generateFilterMethod(
                definition,
                cachedInstances,
                compiledLambdas,
                filter,
                compactLayout,
                charVarcharCoercion,
                templateBindings);

        generatePageFilterMethod(definition, selectedPositionsField, filterRowMethod);

        // isDeterministic — baked into bytecode since it depends only on the expression, not the layout
        definition.method("isDeterministic", boolean.class)
                .access(PUBLIC)
                .body()
                .ret(constantBoolean(isDeterministic(filter)));

        // getInputChannels
        MethodDefinition getInputChannelsMethod = definition.method("getInputChannels", InputChannels.class).access(PUBLIC);
        getInputChannelsMethod.body()
                .ret(getInputChannelsMethod.thisVariable().getField(inputChannelsField));

        // constructor(InputChannels inputChannels)
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        MethodDefinition constructor = definition.constructor(inputChannelsParam).access(PUBLIC);
        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();

        body.invokeSuperConstructor()
                .append(thisVariable.setField(inputChannelsField, inputChannelsParam))
                .append(thisVariable.setField(selectedPositionsField, newArray(boolean[].class, constantInt(0))));

        cachedInstances.generateInitializations(thisVariable, body);
        body.ret();

        return definition;
    }

    private static void generatePageFilterMethod(ClassDefinition definition, FieldDefinition selectedPositionsField, MethodDefinition filterRowMethod)
    {
        MethodDefinition filterPositionsMethod = generateFilterPositionsMethod(definition, filterRowMethod);
        MethodDefinition filterRangeMethod = generateFilterRangeMethod(definition, filterRowMethod);

        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter activePositions = arg("activePositions", SelectedPositions.class);

        MethodDefinition method = definition.method("filter", SelectedPositions.class, session, page, activePositions)
                .access(PUBLIC);

        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        Variable size = body.declare("size", activePositions.invoke("size", int.class));
        Variable offset = body.declare("offset", activePositions.invoke("getOffset", int.class));

        body.append(IfStatement.builder()
                .description("grow selectedPositions if necessary")
                .condition(thisVariable.getField(selectedPositionsField).length().lessThan(size))
                .then(thisVariable.setField(selectedPositionsField, newArray(boolean[].class, size)))
                .build());

        Variable selectedPositions = body.declare("selectedPositions", thisVariable.getField(selectedPositionsField));

        body.append(IfStatement.builder()
                .description("iterate activePositions")
                .condition(activePositions.invoke("isList", boolean.class))
                .then(thisVariable.invoke(
                        filterPositionsMethod,
                        session,
                        page,
                        selectedPositions,
                        activePositions.invoke("getPositions", int[].class),
                        offset,
                        size))
                .otherwise(thisVariable.invoke(
                        filterRangeMethod,
                        session,
                        page,
                        selectedPositions,
                        offset,
                        size))
                .build());

        body.ret(invokeStatic(
                PageFilter.class,
                "positionsArrayToSelectedPositions",
                SelectedPositions.class,
                selectedPositions,
                activePositions));
    }

    private static MethodDefinition generateFilterPositionsMethod(ClassDefinition definition, MethodDefinition filterRowMethod)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter selectedPositions = arg("selectedPositions", boolean[].class);
        Parameter positions = arg("positions", int[].class);
        Parameter offset = arg("offset", int.class);
        Parameter size = arg("size", int.class);

        MethodDefinition method = definition.method("filterPositions", void.class, session, page, selectedPositions, positions, offset, size)
                .access(PRIVATE);
        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        Variable index = body.declare(int.class, "index");
        appendInterruptibleLoop(
                body,
                "positions loop",
                index,
                constantInt(0),
                size,
                () -> selectedPositions.setElement(
                        index,
                        thisVariable.invoke(filterRowMethod, session, page, positions.getElement(offset.add(index)))));
        body.ret();
        return method;
    }

    private static MethodDefinition generateFilterRangeMethod(ClassDefinition definition, MethodDefinition filterRowMethod)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter selectedPositions = arg("selectedPositions", boolean[].class);
        Parameter offset = arg("offset", int.class);
        Parameter size = arg("size", int.class);

        MethodDefinition method = definition.method("filterRange", void.class, session, page, selectedPositions, offset, size)
                .access(PRIVATE);
        CodeBlock.Builder body = method.body();
        Variable thisVariable = method.thisVariable();

        Variable index = body.declare(int.class, "index");
        appendInterruptibleLoop(
                body,
                "range based loop",
                index,
                constantInt(0),
                size,
                () -> selectedPositions.setElement(
                        index,
                        thisVariable.invoke(filterRowMethod, session, page, offset.add(index))));
        body.ret();
        return method;
    }

    // Strip-mine interrupt checks into constant-sized full strips plus a tail loop so HotSpot C2
    // sees canonical counted loops with no per-row volatile barrier and no Math.min bounds node.
    private static void appendInterruptibleLoop(
            CodeBlock.Builder body,
            String description,
            Variable index,
            BytecodeExpression start,
            BytecodeExpression end,
            Supplier<Statement> iterationBody)
    {
        body.append(invokeStatic(CompilerOperations.class, "checkInterrupted", void.class));
        Variable fullStripLimit = body.declare("fullStripLimit", end.subtract(constantInt(INTERRUPT_CHECK_INTERVAL)));
        Variable chunkStart = body.declare(int.class, "chunkStart");
        Variable chunkEnd = body.declare(int.class, "chunkEnd");
        body.append(ForLoop.builder()
                .description(description + " full strips")
                .initialize(chunkStart.set(start))
                .condition(chunkStart.lessThanOrEqual(fullStripLimit))
                .update(chunkStart.set(chunkEnd))
                .body(CodeBlock.blockBuilder()
                        .append(chunkEnd.set(chunkStart.add(constantInt(INTERRUPT_CHECK_INTERVAL))))
                        .append(ForLoop.builder()
                                .description(description)
                                .initialize(index.set(chunkStart))
                                .condition(index.lessThan(chunkEnd))
                                .update(index.increment())
                                .body(iterationBody.get())
                                .build())
                        .append(invokeStatic(CompilerOperations.class, "checkInterrupted", void.class))
                        .build())
                .build());
        body.append(IfStatement.builder()
                .description(description + " tail strip")
                .condition(chunkStart.lessThan(end))
                .then(CodeBlock.blockBuilder()
                        .append(ForLoop.builder()
                                .description(description + " tail")
                                .initialize(index.set(chunkStart))
                                .condition(index.lessThan(end))
                                .update(index.increment())
                                .body(iterationBody.get())
                                .build())
                        .append(invokeStatic(CompilerOperations.class, "checkInterrupted", void.class))
                        .build())
                .build());
    }

    private MethodDefinition generateFilterMethod(
            ClassDefinition definition,
            CachedInstanceBinder cachedInstances,
            Map<Lambda, MethodDefinition> compiledLambdas,
            Expression filter,
            Map<Symbol, Integer> compactLayout,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter position = arg("position", int.class);

        MethodDefinition method = definition.method("filter", boolean.class, session, page, position).access(PUBLIC);
        if (isClassDumpEnabled()) {
            method.comment("Filter: " + filter);
        }

        CodeBlock.Builder body = method.body();
        Variable wasNull = body.declare("wasNull", constantFalse());

        ExpressionBytecodeCompiler compiler = new ExpressionBytecodeCompiler(
                definition,
                cachedInstances,
                fieldReferenceCompiler(typeManager.getTypeOperators(), compactLayout, page, position),
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings,
                compiledLambdas,
                method.thisVariable(),
                session);

        BytecodeExpression resultExpression = compiler.compile(filter, body, wasNull);
        Variable result = resultExpression instanceof Variable variable ? variable : body.declare("result", resultExpression);
        body.ret(wasNull.not().and(result));
        return method;
    }

    private static BiFunction<Reference, Variable, BytecodeExpression> fieldReferenceCompilerProjection(
            TypeOperators typeOperators,
            Map<Symbol, Integer> compactLayout,
            InputChannels inputChannels,
            Map<Integer, FieldDefinition> eagerBlockFields,
            Map<Integer, MethodDefinition> lazyBlockLoaders,
            Variable thisVariable,
            Parameter position)
    {
        return (reference, wasNull) -> {
            int field = compactLayout.get(Symbol.from(reference));
            BytecodeExpression block;
            if (inputChannels.isEagerlyLoaded(field)) {
                block = thisVariable.getField(eagerBlockFields.get(field));
            }
            else {
                block = thisVariable.invoke(lazyBlockLoaders.get(field));
            }
            return new InputReferenceExpression(
                    typeOperators,
                    reference.type(),
                    block,
                    position,
                    wasNull);
        };
    }

    // Loads the channel on first use and caches it, so channels in branches no row takes are never loaded
    private static MethodDefinition generateBlockLoader(ClassDefinition definition, FieldDefinition pageField, FieldDefinition blockField, int channel)
    {
        MethodDefinition method = definition.method("loadBlock_" + channel, Block.class).access(PRIVATE);
        Variable thisVariable = method.thisVariable();
        method.body()
                .append(IfStatement.builder()
                        .condition(thisVariable.getField(blockField).isNull())
                        .then(block(thisVariable.setField(blockField, thisVariable.getField(pageField).invoke("getBlock", Block.class, constantInt(channel)))))
                        .build())
                .ret(thisVariable.getField(blockField));
        return method;
    }

    private static BiFunction<Reference, Variable, BytecodeExpression> fieldReferenceCompiler(
            TypeOperators typeOperators,
            Map<Symbol, Integer> compactLayout,
            Parameter page,
            Parameter position)
    {
        return (reference, wasNull) -> {
            int field = compactLayout.get(Symbol.from(reference));
            // Reads through SourcePage.getBlock at each use site so channels skipped by short-circuit evaluation are never loaded
            return new InputReferenceExpression(
                    typeOperators,
                    reference.type(),
                    page.invoke("getBlock", Block.class, constantInt(field)),
                    position,
                    wasNull);
        };
    }
}
