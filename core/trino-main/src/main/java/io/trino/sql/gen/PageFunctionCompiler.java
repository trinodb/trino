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
import io.trino.operator.project.ColumnarScalarFunctionPageProjection;
import io.trino.operator.project.ColumnarScalarFunctionPageProjection.Argument;
import io.trino.operator.project.ConstantPageProjection;
import io.trino.operator.project.GeneratedPageProjection;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.InputPageProjection;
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
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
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
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThanOrEqual;
import static io.airlift.bytecode.expression.BytecodeExpressions.newArray;
import static io.airlift.bytecode.expression.BytecodeExpressions.not;
import static io.airlift.bytecode.expression.BytecodeExpressions.subtract;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.sql.gen.InputReferenceCompiler.generateInputReference;
import static io.trino.sql.gen.LambdaBytecodeGenerator.generateMethodsForLambda;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.CompilerUtils.makeClassName;
import static io.trino.util.Reflection.constructorMethodHandle;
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
            Optional<Supplier<PageProjection>> columnarProjection = compileColumnarProjection(call, layout);
            if (columnarProjection.isPresent()) {
                return columnarProjection.get();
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

    private Optional<Supplier<PageProjection>> compileColumnarProjection(Call call, Map<Symbol, Integer> layout)
    {
        Optional<ProjectionArguments> projectionArguments = createProjectionArguments(call.arguments(), layout);
        if (projectionArguments.isEmpty()) {
            return Optional.empty();
        }

        Optional<ColumnarScalarFunction> implementation = functionManager.getColumnarScalarFunction(call.function());
        if (implementation.isEmpty()) {
            return Optional.empty();
        }

        ProjectionArguments arguments = projectionArguments.orElseThrow();
        boolean deterministic = isDeterministic(call);
        return Optional.of(() -> new ColumnarScalarFunctionPageProjection(
                call,
                deterministic,
                arguments.inputChannels(),
                arguments.arguments(),
                implementation.orElseThrow()));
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
        generateProcessPositionsMethod(classDefinition, session, selectedPositions);
        generateProcessRangeMethod(classDefinition, session);

        MethodDefinition method = classDefinition.declareMethod(a(PUBLIC), "process", type(Block.class), ImmutableList.of());

        Scope scope = method.getScope();
        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        Variable from = scope.declareVariable("from", body, thisVariable.getField(selectedPositions).invoke("getOffset", int.class));
        Variable to = scope.declareVariable("to", body, add(from, thisVariable.getField(selectedPositions).invoke("size", int.class)));

        body.append(new IfStatement()
                .condition(thisVariable.getField(selectedPositions).invoke("isList", boolean.class))
                .ifTrue(thisVariable.invoke("processPositions", void.class, from, to))
                .ifFalse(thisVariable.invoke("processRange", void.class, from, to)));

        body.comment("return this.blockBuilder.build();")
                .append(thisVariable.getField(blockBuilder).invoke("build", Block.class))
                .retObject();

        return method;
    }

    private static void generateProcessPositionsMethod(
            ClassDefinition classDefinition,
            FieldDefinition session,
            FieldDefinition selectedPositions)
    {
        Parameter from = arg("from", int.class);
        Parameter to = arg("to", int.class);
        MethodDefinition method = classDefinition.declareMethod(a(PRIVATE), "processPositions", type(void.class), ImmutableList.of(from, to));

        Scope scope = method.getScope();
        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        Variable positions = scope.declareVariable("positions", body, thisVariable.getField(selectedPositions).invoke("getPositions", int[].class));
        Variable fullStripLimit = scope.declareVariable(int.class, "fullStripLimit");
        Variable chunkStart = scope.declareVariable(int.class, "chunkStart");
        Variable chunkEnd = scope.declareVariable(int.class, "chunkEnd");
        Variable index = scope.declareVariable(int.class, "index");

        body.append(generateInterruptibleLoop(
                        "positions loop",
                        fullStripLimit,
                        chunkStart,
                        chunkEnd,
                        index,
                        from,
                        to,
                        thisVariable.invoke("evaluate", void.class, thisVariable.getField(session), positions.getElement(index))))
                .ret();
    }

    private static void generateProcessRangeMethod(
            ClassDefinition classDefinition,
            FieldDefinition session)
    {
        Parameter from = arg("from", int.class);
        Parameter to = arg("to", int.class);
        MethodDefinition method = classDefinition.declareMethod(a(PRIVATE), "processRange", type(void.class), ImmutableList.of(from, to));

        Scope scope = method.getScope();
        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        Variable fullStripLimit = scope.declareVariable(int.class, "fullStripLimit");
        Variable chunkStart = scope.declareVariable(int.class, "chunkStart");
        Variable chunkEnd = scope.declareVariable(int.class, "chunkEnd");
        Variable index = scope.declareVariable(int.class, "index");

        body.append(generateInterruptibleLoop(
                        "range based loop",
                        fullStripLimit,
                        chunkStart,
                        chunkEnd,
                        index,
                        from,
                        to,
                        thisVariable.invoke("evaluate", void.class, thisVariable.getField(session), index)))
                .ret();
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

        MethodDefinition method = classDefinition.declareMethod(
                a(PUBLIC),
                "filter",
                type(SelectedPositions.class),
                ImmutableList.<Parameter>builder()
                        .add(session)
                        .add(page)
                        .build());

        Scope scope = method.getScope();
        Variable thisVariable = method.getThis();
        BytecodeBlock body = method.getBody();

        Variable positionCount = scope.declareVariable("positionCount", body, page.invoke("getPositionCount", int.class));

        body.append(new IfStatement("grow selectedPositions if necessary")
                .condition(lessThan(thisVariable.getField(selectedPositionsField).length(), positionCount))
                .ifTrue(thisVariable.setField(selectedPositionsField, newArray(type(boolean[].class), positionCount))));

        Variable selectedPositions = scope.declareVariable("selectedPositions", body, thisVariable.getField(selectedPositionsField));
        Variable fullStripLimit = scope.declareVariable(int.class, "fullStripLimit");
        Variable chunkStart = scope.declareVariable(int.class, "chunkStart");
        Variable chunkEnd = scope.declareVariable(int.class, "chunkEnd");
        Variable position = scope.declareVariable(int.class, "position");
        body.append(generateInterruptibleLoop(
                "filter loop",
                fullStripLimit,
                chunkStart,
                chunkEnd,
                position,
                constantInt(0),
                positionCount,
                selectedPositions.setElement(position, thisVariable.invoke("filter", boolean.class, session, page, position))));

        body.append(invokeStatic(
                PageFilter.class,
                "positionsArrayToSelectedPositions",
                SelectedPositions.class,
                selectedPositions,
                positionCount)
                .ret());

        return method;
    }

    // Strip-mine interrupt checks into constant-sized full strips plus a tail loop so HotSpot C2
    // sees canonical counted loops with no per-row volatile barrier and no Math.min bounds node.
    private static BytecodeNode generateInterruptibleLoop(
            String comment,
            Variable fullStripLimit,
            Variable chunkStart,
            Variable chunkEnd,
            Variable index,
            BytecodeExpression start,
            BytecodeExpression end,
            BytecodeNode iterationBody)
    {
        return new BytecodeBlock()
                .append(invokeStatic(CompilerOperations.class, "checkInterrupted", void.class))
                .append(fullStripLimit.set(subtract(end, constantInt(INTERRUPT_CHECK_INTERVAL))))
                .append(new ForLoop(comment + " full strips")
                        .initialize(chunkStart.set(start))
                        .condition(lessThanOrEqual(chunkStart, fullStripLimit))
                        .update(chunkStart.set(chunkEnd))
                        .body(new BytecodeBlock()
                                .append(chunkEnd.set(add(chunkStart, constantInt(INTERRUPT_CHECK_INTERVAL))))
                                .append(new ForLoop(comment)
                                        .initialize(index.set(chunkStart))
                                        .condition(lessThan(index, chunkEnd))
                                        .update(index.increment())
                                        .body(iterationBody))
                                .append(invokeStatic(CompilerOperations.class, "checkInterrupted", void.class))))
                .append(new IfStatement(comment + " tail strip")
                        .condition(lessThan(chunkStart, end))
                        .ifTrue(new BytecodeBlock()
                                .append(new ForLoop(comment + " tail")
                                        .initialize(index.set(chunkStart))
                                        .condition(lessThan(index, end))
                                        .update(index.increment())
                                        .body(iterationBody))
                                .append(invokeStatic(CompilerOperations.class, "checkInterrupted", void.class))));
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
