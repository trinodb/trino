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
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.ParameterizedType;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.ForLoop;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.CoalescePageProjection;
import io.trino.operator.project.ColumnarScalarFunctionPageProjection;
import io.trino.operator.project.ColumnarScalarFunctionPageProjection.Argument;
import io.trino.operator.project.ConstantPageProjection;
import io.trino.operator.project.DictionaryAwarePageProjection;
import io.trino.operator.project.GeneratedPageProjection;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.InputPageProjection;
import io.trino.operator.project.IsNullPageProjection;
import io.trino.operator.project.PageFieldsToInputParametersRewriter;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProjection;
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
import io.trino.sql.gen.LambdaBytecodeGenerator.CompiledLambda;
import io.trino.sql.gen.tile.TilePageProjection;
import io.trino.sql.gen.tile.TileProgram;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static com.google.common.base.Throwables.throwIfInstanceOf;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.add;
import static io.airlift.bytecode.expression.BytecodeExpressions.and;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantBoolean;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeStatic;
import static io.airlift.bytecode.expression.BytecodeExpressions.isNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThan;
import static io.airlift.bytecode.expression.BytecodeExpressions.newArray;
import static io.airlift.bytecode.expression.BytecodeExpressions.not;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.gen.InputReferenceCompiler.generateInputReference;
import static io.trino.sql.gen.LambdaBytecodeGenerator.generateMethodsForLambda;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.CompilerUtils.makeClassName;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.util.Objects.requireNonNull;

public class PageFunctionCompiler
{
    private final FunctionManager functionManager;
    private final Metadata metadata;
    private final TypeManager typeManager;

    private record CompiledProjection(MethodHandle constructor, boolean deterministic) {}

    private record ProjectionArguments(InputChannels inputChannels, List<Argument> arguments) {}

    private record CacheKey(Expression expression, CharVarcharCoercion charVarcharCoercion) {}

    private final NonEvictableCache<CacheKey, CompiledProjection> projectionCache;
    private final NonEvictableCache<CacheKey, Class<? extends PageFilter>> filterCache;

    // Templates cache generated bytes keyed on the expression structure with constant values
    // stripped: structurally identical expressions with different literals share one
    // compiled template
    private final ClassTemplateCache<PageProjectionWork> projectionTemplates;
    private final ClassTemplateCache<PageFilter> filterTemplates;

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

        CompiledProjection compiled;
        try {
            if (projectionCache == null) {
                compiled = compileProjectionClass(projection, layout, charVarcharCoercion, classNameSuffix);
            }
            else {
                compiled = projectionCache.get(new CacheKey(projection, charVarcharCoercion), () -> compileProjectionClass(projection, layout, charVarcharCoercion, Optional.empty()));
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

        // Always compute InputChannels from the caller's layout
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(projection, layout);
        MethodHandle constructor = compiled.constructor();
        boolean deterministic = compiled.deterministic();
        return () -> new GeneratedPageProjection(projection, deterministic, result.inputChannels(), constructor);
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
            return Optional.of(compileProjection(source, layout, charVarcharCoercion, classNameSuffix, true, vectorizedExpressionsEnabled));
        }

        ResolvedFunction coercion = metadata.getCoercion(charVarcharCoercion, source.type(), cast.type());
        return compileColumnarProjection(cast, coercion, ImmutableList.of(source), layout);
    }

    private Optional<Supplier<PageProjection>> compileTileProjection(
            Expression projection,
            Map<Symbol, Integer> layout,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix)
    {
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(projection, layout);
        Optional<TileProgram> tileProgram = compileTileProgram(projection, result.compactLayout());
        if (tileProgram.isEmpty()) {
            return Optional.empty();
        }
        TileProgram program = tileProgram.orElseThrow();
        // Tiles load a column even if no row needs it
        if (!program.loads().stream().allMatch(load -> result.inputChannels().isEagerlyLoaded(load.channel()))) {
            return Optional.empty();
        }
        Optional<Supplier<PageProjection>> part = program.part()
                .flatMap(tilePart -> compileTilePart(tilePart.expression(), program.steps().size(), result, charVarcharCoercion, classNameSuffix));
        if (part.isEmpty() && program.part().isPresent()) {
            return Optional.empty();
        }

        // Most queries never replay a page, so the class is generated on the first replay, once for all drivers
        Supplier<Supplier<PageProjection>> generatedProjection = Suppliers.memoize(() ->
                compileProjection(projection, result.compactLayout(), charVarcharCoercion, classNameSuffix, true, false));
        return Optional.of(() -> new TilePageProjection(
                projection,
                program,
                part.map(Supplier::get),
                result.inputChannels(),
                () -> generatedProjection.get().get()));
    }

    /// Compiles the part of a tile projection that has no kernel. Returns empty if tiles would save too little to pay for a
    /// separate block and loop.
    private Optional<Supplier<PageProjection>> compileTilePart(
            Expression part,
            int operationsInTiles,
            PageFieldsToInputParametersRewriter.Result projectionInputs,
            CharVarcharCoercion charVarcharCoercion,
            Optional<String> classNameSuffix)
    {
        Map<Symbol, Integer> layout = projectionInputs.compactLayout();
        Optional<Supplier<PageProjection>> columnarPart = switch (part) {
            case Call call -> compileColumnarProjection(call, call.function(), call.arguments(), layout);
            case Cast cast when cast.kind() == Cast.Kind.CONVERT -> compileCastProjection(cast, layout, charVarcharCoercion, classNameSuffix, false);
            case Coalesce coalesce -> compileColumnarCoalesceProjection(coalesce, layout);
            case FieldReference fieldReference -> compileRowFieldProjection(fieldReference, layout);
            default -> Optional.empty();
        };
        // One operation in tiles is worth it if it keeps a columnar part out of row-wise code, but not if the part needs that anyway
        if (columnarPart.isEmpty() && operationsInTiles < 2) {
            return Optional.empty();
        }
        Supplier<PageProjection> compiledPart = columnarPart.orElseGet(() -> compileProjection(part, layout, charVarcharCoercion, classNameSuffix, true, false));

        // The page processor only evaluates a dictionary once if the whole projection reads one column. A column that the part
        // may not need is left out, because the dictionary-aware projection always loads it.
        InputChannels partChannels = rewritePageFieldsToInputParameters(part, layout).inputChannels();
        if (projectionInputs.inputChannels().size() > 1 && partChannels.size() == 1 && partChannels.isEagerlyLoaded(0)) {
            // The ids of the result are only read inside the tile projection, so they need no relation to other blocks
            return Optional.of(() -> new DictionaryAwarePageProjection(compiledPart.get(), _ -> randomDictionaryId()));
        }
        return Optional.of(compiledPart);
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
        return Optional.of(new ProjectionArguments(new InputChannels(List.copyOf(inputChannels.keySet())), List.copyOf(arguments)));
    }

    private static Optional<Supplier<PageProjection>> compileRowFieldProjection(FieldReference fieldReference, Map<Symbol, Integer> layout)
    {
        List<Integer> fields = new ArrayList<>();
        Expression base = fieldReference;
        while (base instanceof FieldReference field) {
            fields.add(field.field());
            base = field.base();
        }
        if (!(base instanceof Reference reference)) {
            return Optional.empty();
        }

        Integer inputChannel = layout.get(Symbol.from(reference));
        if (inputChannel == null) {
            return Optional.empty();
        }
        Collections.reverse(fields);
        return Optional.of(() -> new RowFieldPageProjection(fieldReference, inputChannel, fields));
    }

    private CompiledProjection compileProjectionClass(Expression projection, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(projection, layout);

        Class<?> pageProjectionWorkClass;
        try {
            pageProjectionWorkClass = projectionTemplates.defineClass(
                    projection,
                    ImmutableList.of(charVarcharCoercion),
                    callSiteBinder -> definePageProjectWorkClass(projection, result.compactLayout(), result.inputChannels(), callSiteBinder, charVarcharCoercion, classNameSuffix));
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

    private static ParameterizedType generateProjectionWorkClassName(Optional<String> classNameSuffix)
    {
        return makeClassName("PageProjectionWork", classNameSuffix);
    }

    private ClassDefinition definePageProjectWorkClass(Expression projection, Map<Symbol, Integer> compactLayout, InputChannels inputChannels, CallSiteBinder callSiteBinder, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                generateProjectionWorkClassName(classNameSuffix),
                type(Object.class),
                type(PageProjectionWork.class));

        FieldDefinition blockBuilderField = classDefinition.declareField(a(PRIVATE, FINAL), "blockBuilder", BlockBuilder.class);
        FieldDefinition sessionField = classDefinition.declareField(a(PRIVATE, FINAL), "session", ConnectorSession.class);
        FieldDefinition selectedPositionsField = classDefinition.declareField(a(PRIVATE, FINAL), "selectedPositions", SelectedPositions.class);
        FieldDefinition pageField = classDefinition.declareField(a(PRIVATE, FINAL), "page", SourcePage.class);

        CachedInstanceBinder cachedInstanceBinder = new CachedInstanceBinder(classDefinition, callSiteBinder);

        // process
        generateProcessMethod(classDefinition, blockBuilderField, sessionField, selectedPositionsField);

        // evaluate
        Map<Lambda, CompiledLambda> compiledLambdaMap = generateMethodsForLambda(classDefinition, callSiteBinder, cachedInstanceBinder, projection, functionManager, metadata, typeManager, charVarcharCoercion);
        generateEvaluateMethod(classDefinition, callSiteBinder, cachedInstanceBinder, compiledLambdaMap, projection, compactLayout, inputChannels, charVarcharCoercion, blockBuilderField);

        // constructor
        Parameter blockBuilder = arg("blockBuilder", BlockBuilder.class);
        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter selectedPositions = arg("selectedPositions", SelectedPositions.class);

        MethodDefinition constructorDefinition = classDefinition.declareConstructor(a(PUBLIC), blockBuilder, session, page, selectedPositions);

        BytecodeBlock body = constructorDefinition.getBody();
        Variable thisVariable = constructorDefinition.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class)
                .append(thisVariable.setField(blockBuilderField, blockBuilder))
                .append(thisVariable.setField(sessionField, session))
                .append(thisVariable.setField(selectedPositionsField, selectedPositions))
                .append(thisVariable.setField(pageField, page));

        for (int channel = 0; channel < inputChannels.size(); channel++) {
            if (inputChannels.isEagerlyLoaded(channel)) {
                FieldDefinition blockField = classDefinition.declareField(a(PRIVATE, FINAL), "block_" + channel, Block.class);
                body.append(thisVariable.setField(blockField, page.invoke("getBlock", Block.class, constantInt(channel))));
            }
            else {
                generateBlockLoader(classDefinition, pageField, channel);
            }
        }

        cachedInstanceBinder.generateInitializations(thisVariable, body);
        body.ret();

        return classDefinition;
    }

    private static MethodDefinition generateProcessMethod(
            ClassDefinition classDefinition,
            FieldDefinition blockBuilder,
            FieldDefinition session,
            FieldDefinition selectedPositions)
    {
        MethodDefinition method = classDefinition.declareMethod(a(PUBLIC), "process", type(Block.class), ImmutableList.of());

        Scope scope = method.getScope();
        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        Variable from = scope.declareVariable("from", body, thisVariable.getField(selectedPositions).invoke("getOffset", int.class));
        Variable to = scope.declareVariable("to", body, add(thisVariable.getField(selectedPositions).invoke("getOffset", int.class), thisVariable.getField(selectedPositions).invoke("size", int.class)));
        Variable positions = scope.declareVariable(int[].class, "positions");
        Variable index = scope.declareVariable(int.class, "index");

        IfStatement ifStatement = new IfStatement()
                .condition(thisVariable.getField(selectedPositions).invoke("isList", boolean.class));
        body.append(ifStatement);

        ifStatement.ifTrue(new BytecodeBlock()
                .append(positions.set(thisVariable.getField(selectedPositions).invoke("getPositions", int[].class)))
                .append(new ForLoop("positions loop")
                        .initialize(index.set(from))
                        .condition(lessThan(index, to))
                        .update(index.increment())
                        .body(new BytecodeBlock()
                                .append(thisVariable.invoke("evaluate", void.class, thisVariable.getField(session), positions.getElement(index))))));

        ifStatement.ifFalse(new ForLoop("range based loop")
                .initialize(index.set(from))
                .condition(lessThan(index, to))
                .update(index.increment())
                .body(new BytecodeBlock()
                        .append(thisVariable.invoke("evaluate", void.class, thisVariable.getField(session), index))));

        body.comment("return this.blockBuilder.build();")
                .append(thisVariable.getField(blockBuilder).invoke("build", Block.class))
                .retObject();

        return method;
    }

    private MethodDefinition generateEvaluateMethod(
            ClassDefinition classDefinition,
            CallSiteBinder callSiteBinder,
            CachedInstanceBinder cachedInstanceBinder,
            Map<Lambda, CompiledLambda> compiledLambdaMap,
            Expression projection,
            Map<Symbol, Integer> compactLayout,
            InputChannels inputChannels,
            CharVarcharCoercion charVarcharCoercion,
            FieldDefinition blockBuilder)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter position = arg("position", int.class);

        MethodDefinition method = classDefinition.declareMethod(
                a(PRIVATE),
                "evaluate",
                type(void.class),
                ImmutableList.<Parameter>builder()
                        .add(session)
                        .add(position)
                        .build());

        if (isClassDumpEnabled()) {
            method.comment("Projection: %s", projection);
        }

        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();
        Variable thisVariable = method.getThis();

        scope.declareVariable("wasNull", body, constantFalse());
        ExpressionBytecodeCompiler compiler = new ExpressionBytecodeCompiler(
                classDefinition,
                callSiteBinder,
                cachedInstanceBinder,
                fieldReferenceCompilerProjection(typeManager.getTypeOperators(), compactLayout, inputChannels, callSiteBinder),
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                compiledLambdaMap,
                ImmutableList.of(session, position));

        body.append(compiler.compileToBlock(projection, projection.type(), scope, thisVariable.getField(blockBuilder)))
                .ret();
        return method;
    }

    public Supplier<PageFilter> compileFilter(Expression filter, Map<Symbol, Integer> layout, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        requireNonNull(filter, "filter is null");

        Class<? extends PageFilter> filterClass;
        try {
            if (filterCache == null) {
                filterClass = compileFilterClass(filter, layout, charVarcharCoercion, classNameSuffix);
            }
            else {
                filterClass = filterCache.get(new CacheKey(filter, charVarcharCoercion), () -> compileFilterClass(filter, layout, charVarcharCoercion, Optional.empty()));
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

        // Always compute InputChannels from the caller's layout
        PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(filter, layout);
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
                    callSiteBinder -> defineFilterClass(filter, result.compactLayout(), callSiteBinder, charVarcharCoercion, classNameSuffix));
        }
        catch (TrinoException e) {
            throw e;
        }
        catch (Exception e) {
            if (isCompilerLimitExceeded(e)) {
                throw new TrinoException(
                        QUERY_EXCEEDED_COMPILER_LIMIT,
                        "Query exceeded maximum filters. Please reduce the number of filters referenced and re-run the query.",
                        e);
            }
            throw new TrinoException(COMPILER_ERROR, filter.toString(), e.getCause());
        }
    }

    private static ParameterizedType generateFilterClassName(Optional<String> classNameSuffix)
    {
        return makeClassName(PageFilter.class.getSimpleName(), classNameSuffix);
    }

    private ClassDefinition defineFilterClass(Expression filter, Map<Symbol, Integer> compactLayout, CallSiteBinder callSiteBinder, CharVarcharCoercion charVarcharCoercion, Optional<String> classNameSuffix)
    {
        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                generateFilterClassName(classNameSuffix),
                type(Object.class),
                type(PageFilter.class));

        CachedInstanceBinder cachedInstanceBinder = new CachedInstanceBinder(classDefinition, callSiteBinder);

        FieldDefinition inputChannelsField = classDefinition.declareField(a(PRIVATE, FINAL), "inputChannels", InputChannels.class);

        Map<Lambda, CompiledLambda> compiledLambdaMap = generateMethodsForLambda(classDefinition, callSiteBinder, cachedInstanceBinder, filter, functionManager, metadata, typeManager, charVarcharCoercion);
        generateFilterMethod(classDefinition, callSiteBinder, cachedInstanceBinder, compiledLambdaMap, filter, compactLayout, charVarcharCoercion);

        FieldDefinition selectedPositions = classDefinition.declareField(a(PRIVATE), "selectedPositions", boolean[].class);
        generatePageFilterMethod(classDefinition, selectedPositions);

        // isDeterministic — baked into bytecode since it depends only on the expression, not the layout
        classDefinition.declareMethod(a(PUBLIC), "isDeterministic", type(boolean.class))
                .getBody()
                .append(constantBoolean(isDeterministic(filter)))
                .retBoolean();

        // getInputChannels
        MethodDefinition getInputChannelsMethod = classDefinition.declareMethod(a(PUBLIC), "getInputChannels", type(InputChannels.class));
        getInputChannelsMethod.getBody()
                .append(getInputChannelsMethod.getThis().getField(inputChannelsField))
                .retObject();

        // constructor(InputChannels inputChannels)
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);

        MethodDefinition constructorDefinition = classDefinition.declareConstructor(a(PUBLIC), inputChannelsParam);
        BytecodeBlock body = constructorDefinition.getBody();
        Variable thisVariable = constructorDefinition.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class);

        body.append(thisVariable.setField(inputChannelsField, inputChannelsParam));
        body.append(thisVariable.setField(selectedPositions, newArray(type(boolean[].class), 0)));

        cachedInstanceBinder.generateInitializations(thisVariable, body);
        body.ret();

        return classDefinition;
    }

    private static MethodDefinition generatePageFilterMethod(ClassDefinition classDefinition, FieldDefinition selectedPositionsField)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter activePositions = arg("activePositions", SelectedPositions.class);

        MethodDefinition method = classDefinition.declareMethod(
                a(PUBLIC),
                "filter",
                type(SelectedPositions.class),
                ImmutableList.<Parameter>builder()
                        .add(session)
                        .add(page)
                        .add(activePositions)
                        .build());

        Scope scope = method.getScope();
        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        Variable size = scope.declareVariable("size", body, activePositions.invoke("size", int.class));
        Variable offset = scope.declareVariable("offset", body, activePositions.invoke("getOffset", int.class));

        body.append(new IfStatement("grow selectedPositions if necessary")
                .condition(lessThan(thisVariable.getField(selectedPositionsField).length(), size))
                .ifTrue(thisVariable.setField(selectedPositionsField, newArray(type(boolean[].class), size))));

        Variable selectedPositions = scope.declareVariable("selectedPositions", body, thisVariable.getField(selectedPositionsField));
        Variable index = scope.declareVariable(int.class, "index");
        Variable positions = scope.declareVariable(int[].class, "positions");

        body.append(new IfStatement("iterate activePositions")
                .condition(activePositions.invoke("isList", boolean.class))
                .ifTrue(new BytecodeBlock()
                        .append(positions.set(activePositions.invoke("getPositions", int[].class)))
                        .append(new ForLoop("positions loop")
                                .initialize(index.set(constantInt(0)))
                                .condition(lessThan(index, size))
                                .update(index.increment())
                                .body(selectedPositions.setElement(
                                        index,
                                        thisVariable.invoke("filter", boolean.class, session, page, positions.getElement(add(offset, index)))))))
                .ifFalse(new ForLoop("range based loop")
                        .initialize(index.set(constantInt(0)))
                        .condition(lessThan(index, size))
                        .update(index.increment())
                        .body(selectedPositions.setElement(
                                index,
                                thisVariable.invoke("filter", boolean.class, session, page, add(offset, index))))));

        body.append(invokeStatic(
                PageFilter.class,
                "positionsArrayToSelectedPositions",
                SelectedPositions.class,
                selectedPositions,
                activePositions)
                .ret());

        return method;
    }

    private MethodDefinition generateFilterMethod(
            ClassDefinition classDefinition,
            CallSiteBinder callSiteBinder,
            CachedInstanceBinder cachedInstanceBinder,
            Map<Lambda, CompiledLambda> compiledLambdaMap,
            Expression filter,
            Map<Symbol, Integer> compactLayout,
            CharVarcharCoercion charVarcharCoercion)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter page = arg("page", SourcePage.class);
        Parameter position = arg("position", int.class);

        MethodDefinition method = classDefinition.declareMethod(
                a(PUBLIC),
                "filter",
                type(boolean.class),
                ImmutableList.<Parameter>builder()
                        .add(session)
                        .add(page)
                        .add(position)
                        .build());

        if (isClassDumpEnabled()) {
            method.comment("Filter: %s", filter);
        }

        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();

        Variable wasNullVariable = scope.declareVariable("wasNull", body, constantFalse());
        ExpressionBytecodeCompiler compiler = new ExpressionBytecodeCompiler(
                classDefinition,
                callSiteBinder,
                cachedInstanceBinder,
                fieldReferenceCompiler(typeManager.getTypeOperators(), compactLayout, callSiteBinder),
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                compiledLambdaMap,
                ImmutableList.of(page, position));

        Variable result = scope.declareVariable(boolean.class, "result");
        body.append(compiler.compile(filter, scope))
                // store result so we can check for null
                .putVariable(result)
                .append(and(not(wasNullVariable), result).ret());
        return method;
    }

    private static BiFunction<Reference, Scope, BytecodeNode> fieldReferenceCompilerProjection(TypeOperators typeOperators, Map<Symbol, Integer> compactLayout, InputChannels inputChannels, CallSiteBinder callSiteBinder)
    {
        return (reference, scope) -> {
            int field = compactLayout.get(Symbol.from(reference));
            BytecodeExpression block;
            if (inputChannels.isEagerlyLoaded(field)) {
                block = scope.getThis().getField("block_" + field, Block.class);
            }
            else {
                block = scope.getThis().invoke("loadBlock_" + field, Block.class);
            }
            return generateInputReference(
                    typeOperators,
                    callSiteBinder,
                    scope,
                    reference.type(),
                    block,
                    scope.getVariable("position"));
        };
    }

    // Loads the channel on first use and caches it, so channels in branches no row takes are never loaded
    private static void generateBlockLoader(ClassDefinition classDefinition, FieldDefinition pageField, int channel)
    {
        FieldDefinition blockField = classDefinition.declareField(a(PRIVATE), "block_" + channel, Block.class);
        MethodDefinition method = classDefinition.declareMethod(a(PRIVATE), "loadBlock_" + channel, type(Block.class));
        Variable thisVariable = method.getThis();
        method.getBody()
                .append(new IfStatement()
                        .condition(isNull(thisVariable.getField(blockField)))
                        .ifTrue(thisVariable.setField(blockField, thisVariable.getField(pageField).invoke("getBlock", Block.class, constantInt(channel)))))
                .append(thisVariable.getField(blockField))
                .retObject();
    }

    private static BiFunction<Reference, Scope, BytecodeNode> fieldReferenceCompiler(TypeOperators typeOperators, Map<Symbol, Integer> compactLayout, CallSiteBinder callSiteBinder)
    {
        return (reference, scope) -> {
            int field = compactLayout.get(Symbol.from(reference));
            // Reads through SourcePage.getBlock at each use site so channels skipped by short-circuit evaluation are never loaded
            return generateInputReference(
                    typeOperators,
                    callSiteBinder,
                    scope,
                    reference.type(),
                    scope.getVariable("page").invoke("getBlock", Block.class, constantInt(field)),
                    scope.getVariable("position"));
        };
    }
}
