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

import com.google.common.collect.ImmutableList;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.ForLoop;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;
import jakarta.annotation.Nullable;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.add;
import static io.airlift.bytecode.expression.BytecodeExpressions.and;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantTrue;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeStatic;
import static io.airlift.bytecode.expression.BytecodeExpressions.isNotNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.isNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThan;
import static io.airlift.bytecode.expression.BytecodeExpressions.or;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.declareBlockVariables;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateBlockMayHaveNull;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateBlockPositionNotNull;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.updateOutputPositions;

final class ColumnarFilterLoopGenerator
{
    private ColumnarFilterLoopGenerator() {}

    @FunctionalInterface
    interface RawEvaluator
    {
        BytecodeNode evaluate(Scope scope, Variable result, Function<Integer, BytecodeExpression> rawValueReader);
    }

    @FunctionalInterface
    interface FallbackEvaluator
    {
        BytecodeNode evaluate(Scope scope, Variable position, Variable result);
    }

    enum RawBlockKind
    {
        BYTE(ByteArrayBlock.class, byte[].class),
        SHORT(ShortArrayBlock.class, short[].class),
        INT(IntArrayBlock.class, int[].class),
        LONG(LongArrayBlock.class, long[].class),
        DOUBLE(LongArrayBlock.class, long[].class);

        private final Class<?> blockClass;
        private final Class<?> arrayClass;

        RawBlockKind(Class<?> blockClass, Class<?> arrayClass)
        {
            this.blockClass = blockClass;
            this.arrayClass = arrayClass;
        }

        static Optional<RawBlockKind> forType(Type type)
        {
            // Restrict to built-in types whose getters directly widen or reinterpret the stored
            // primitive array element without custom decoding (a plugin type could transform bits).
            if (isDirectLongComparisonValidType(type)
                    || type instanceof RealType
                    || (type instanceof TimeWithTimeZoneType timeWithTimeZoneType && timeWithTimeZoneType.isShort())
                    || (type instanceof TimestampWithTimeZoneType timestampWithTimeZoneType && timestampWithTimeZoneType.isShort())
                    || type instanceof IntervalYearMonthType
                    || (type instanceof IntervalDayTimeType intervalDayTimeType && intervalDayTimeType.isShort())) {
                Class<? extends ValueBlock> blockType = type.getValueBlockType();
                if (blockType == ByteArrayBlock.class) {
                    return Optional.of(BYTE);
                }
                if (blockType == ShortArrayBlock.class) {
                    return Optional.of(SHORT);
                }
                if (blockType == IntArrayBlock.class) {
                    return Optional.of(INT);
                }
                if (blockType == LongArrayBlock.class) {
                    return Optional.of(LONG);
                }
            }
            if (type instanceof DoubleType) {
                return Optional.of(DOUBLE);
            }
            return Optional.empty();
        }

        BytecodeExpression readValue(Variable rawValues, Variable rawOffset, BytecodeExpression position)
        {
            BytecodeExpression element = rawValues.getElement(add(rawOffset, position));
            return switch (this) {
                case BYTE, SHORT, INT -> element.cast(long.class);
                case LONG -> element;
                case DOUBLE -> invokeStatic(Double.class, "longBitsToDouble", double.class, element);
            };
        }
    }

    static Optional<Map<Integer, RawBlockKind>> extractRawFieldKinds(List<? extends Expression> expressions, Map<Symbol, Integer> layout, List<Boolean> argumentNullable)
    {
        Map<Integer, RawBlockKind> kinds = new LinkedHashMap<>();
        for (int i = 0; i < expressions.size(); i++) {
            if (!(expressions.get(i) instanceof Reference reference)) {
                continue;
            }
            if (argumentNullable.get(i)) {
                return Optional.empty();
            }
            Optional<RawBlockKind> kind = RawBlockKind.forType(reference.type());
            if (kind.isEmpty()) {
                return Optional.empty();
            }
            Integer field = layout.get(Symbol.from(reference));
            checkState(field != null, "Reference not in layout: %s", reference.name());
            RawBlockKind previous = kinds.putIfAbsent(field, kind.get());
            if (previous != null && previous != kind.get()) {
                return Optional.empty();
            }
        }
        if (kinds.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(kinds);
    }

    static void generateFilterMethods(
            ClassDefinition classDefinition,
            List<? extends Expression> arguments,
            Map<Symbol, Integer> layout,
            List<Boolean> argumentNullable,
            @Nullable Map<Integer, RawBlockKind> rawFieldKinds,
            @Nullable BiConsumer<Scope, BytecodeBlock> rawSetup,
            @Nullable RawEvaluator rawEvaluator,
            FallbackEvaluator fallbackEvaluator)
    {
        generateFilterMethod(classDefinition, false, arguments, layout, argumentNullable, rawFieldKinds, rawSetup, rawEvaluator, fallbackEvaluator);
        generateFilterMethod(classDefinition, true, arguments, layout, argumentNullable, rawFieldKinds, rawSetup, rawEvaluator, fallbackEvaluator);
    }

    private record FilterMethodContext(
            MethodDefinition method,
            Scope scope,
            BytecodeBlock body,
            List<Parameter> parameters,
            Parameter outputPositions,
            @Nullable Parameter activePositions,
            Parameter offset,
            Parameter size,
            Variable outputPositionsCount,
            @Nullable Variable index,
            Variable position,
            Variable result) {}

    private static FilterMethodContext declareFilterMethod(
            ClassDefinition classDefinition,
            boolean isPublic,
            String methodName,
            boolean isList,
            List<? extends Expression> arguments,
            Map<Symbol, Integer> layout)
    {
        Parameter session = arg("session", ConnectorSession.class);
        Parameter outputPositions = arg("outputPositions", int[].class);
        Parameter activePositions = isList ? arg("activePositions", int[].class) : null;
        Parameter offset = arg("offset", int.class);
        Parameter size = arg("size", int.class);
        Parameter page = arg("page", SourcePage.class);
        List<Parameter> parameters;
        if (isList) {
            parameters = ImmutableList.of(session, outputPositions, activePositions, offset, size, page);
        }
        else {
            parameters = ImmutableList.of(session, outputPositions, offset, size, page);
        }

        MethodDefinition method = classDefinition.declareMethod(
                isPublic ? a(PUBLIC) : a(PRIVATE),
                methodName,
                type(int.class),
                parameters);
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();
        declareBlockVariables(arguments, layout, page, scope, body);

        Variable outputPositionsCount = scope.declareVariable("outputPositionsCount", body, constantInt(0));
        Variable index = isList ? scope.declareVariable(int.class, "index") : null;
        Variable position = scope.declareVariable(int.class, "position");
        Variable result = scope.declareVariable(boolean.class, "result");

        return new FilterMethodContext(method, scope, body, parameters, outputPositions, activePositions, offset, size, outputPositionsCount, index, position, result);
    }

    private static void generateFilterMethod(
            ClassDefinition classDefinition,
            boolean isList,
            List<? extends Expression> arguments,
            Map<Symbol, Integer> layout,
            List<Boolean> argumentNullable,
            @Nullable Map<Integer, RawBlockKind> rawFieldKinds,
            @Nullable BiConsumer<Scope, BytecodeBlock> rawSetup,
            @Nullable RawEvaluator rawEvaluator,
            FallbackEvaluator fallbackEvaluator)
    {
        String methodName = isList ? "filterPositionsList" : "filterPositionsRange";
        FilterMethodContext context = declareFilterMethod(classDefinition, true, methodName, isList, arguments, layout);

        if (rawFieldKinds != null && rawEvaluator != null) {
            // Outline the generic fallback (dictionary/RLE/encoded blocks) into a separate private
            // method so the hot raw-array filter stays small enough for JIT inlining.
            MethodDefinition fallback = generateFallbackMethod(classDefinition, isList, arguments, layout, argumentNullable, fallbackEvaluator);
            BytecodeBlock fastBody = new BytecodeBlock();
            declareRawVariables(rawFieldKinds, context.scope(), fastBody);
            if (rawSetup != null) {
                rawSetup.accept(context.scope(), fastBody);
            }
            Variable end = context.scope().declareVariable("rawEnd", fastBody, add(context.offset(), context.size()));
            appendLoops(
                    fastBody,
                    isList,
                    anyRawValidityNotNull(rawFieldKinds, context.scope()),
                    allRawPositionsValid(rawFieldKinds, context.scope(), context.position()),
                    () -> rawEvaluator.evaluate(
                            context.scope(),
                            context.result(),
                            field -> readRawValue(field, rawFieldKinds.get(field), context.scope(), context.position())),
                    context.outputPositions(),
                    context.activePositions(),
                    context.offset(),
                    end,
                    context.outputPositionsCount(),
                    context.index(),
                    context.position(),
                    context.result());
            fastBody.append(context.outputPositionsCount().ret());

            context.body().append(new IfStatement()
                    .condition(allBlocksMatch(rawFieldKinds, context.scope()))
                    .ifTrue(fastBody));
            context.body().append(context.scope().getThis().invoke(fallback, context.parameters()).ret());
            return;
        }

        appendGenericBody(context, isList, arguments, layout, argumentNullable, fallbackEvaluator);
        context.body().append(context.outputPositionsCount().ret());
    }

    private static MethodDefinition generateFallbackMethod(
            ClassDefinition classDefinition,
            boolean isList,
            List<? extends Expression> arguments,
            Map<Symbol, Integer> layout,
            List<Boolean> argumentNullable,
            FallbackEvaluator fallbackEvaluator)
    {
        String methodName = isList ? "filterPositionsListFallback" : "filterPositionsRangeFallback";
        FilterMethodContext context = declareFilterMethod(classDefinition, false, methodName, isList, arguments, layout);
        appendGenericBody(context, isList, arguments, layout, argumentNullable, fallbackEvaluator);
        context.body().append(context.outputPositionsCount().ret());
        return context.method();
    }

    private static void appendGenericBody(
            FilterMethodContext context,
            boolean isList,
            List<? extends Expression> arguments,
            Map<Symbol, Integer> layout,
            List<Boolean> argumentNullable,
            FallbackEvaluator fallbackEvaluator)
    {
        appendLoops(
                context.body(),
                isList,
                generateBlockMayHaveNull(arguments, layout, argumentNullable, context.scope()),
                generateBlockPositionNotNull(arguments, layout, argumentNullable, context.scope(), context.position()),
                () -> fallbackEvaluator.evaluate(context.scope(), context.position(), context.result()),
                context.outputPositions(),
                context.activePositions(),
                context.offset(),
                add(context.offset(), context.size()),
                context.outputPositionsCount(),
                context.index(),
                context.position(),
                context.result());
    }

    private static void appendLoops(
            BytecodeBlock target,
            boolean isList,
            BytecodeExpression mayHaveNull,
            BytecodeExpression positionValid,
            Supplier<BytecodeNode> evaluationSupplier,
            Parameter outputPositions,
            @Nullable Parameter activePositions,
            Parameter offset,
            BytecodeExpression end,
            Variable outputPositionsCount,
            @Nullable Variable index,
            Variable position,
            Variable result)
    {
        // Generate the evaluation bytecode separately for the nullable and non-null loops because
        // evaluators (e.g. switch-based IN filters) embed ASM LabelNodes that cannot be reused.
        BytecodeBlock nullableEvaluationAndRecord = new BytecodeBlock()
                .append(evaluationSupplier.get())
                .append(updateOutputPositions(result, position, outputPositions, outputPositionsCount));
        BytecodeBlock nonNullEvaluationAndRecord = new BytecodeBlock()
                .append(evaluationSupplier.get())
                .append(updateOutputPositions(result, position, outputPositions, outputPositionsCount));
        // Skip rows where any non-nullable input argument is null before invoking the evaluator.
        BytecodeNode nullableEvaluation = new IfStatement()
                .condition(positionValid)
                .ifTrue(nullableEvaluationAndRecord);

        Variable loopVariable = isList ? index : position;
        BytecodeNode nullableBody;
        BytecodeNode nonNullBody;
        if (isList) {
            nullableBody = new BytecodeBlock()
                    .append(position.set(activePositions.getElement(index)))
                    .append(nullableEvaluation);
            nonNullBody = new BytecodeBlock()
                    .append(position.set(activePositions.getElement(index)))
                    .append(nonNullEvaluationAndRecord);
        }
        else {
            nullableBody = nullableEvaluation;
            nonNullBody = nonNullEvaluationAndRecord;
        }

        target.append(new IfStatement()
                .condition(mayHaveNull)
                .ifTrue(new ForLoop("nullable loop")
                        .initialize(loopVariable.set(offset))
                        .condition(lessThan(loopVariable, end))
                        .update(loopVariable.increment())
                        .body(nullableBody))
                .ifFalse(new ForLoop("non-null loop")
                        .initialize(loopVariable.set(offset))
                        .condition(lessThan(loopVariable, end))
                        .update(loopVariable.increment())
                        .body(nonNullBody)));
    }

    private static BytecodeExpression allBlocksMatch(Map<Integer, RawBlockKind> fieldKinds, Scope scope)
    {
        BytecodeExpression condition = constantTrue();
        for (Map.Entry<Integer, RawBlockKind> entry : fieldKinds.entrySet()) {
            condition = and(condition, scope.getVariable("block_" + entry.getKey()).instanceOf(entry.getValue().blockClass));
        }
        return condition;
    }

    private static void declareRawVariables(Map<Integer, RawBlockKind> fieldKinds, Scope scope, BytecodeBlock body)
    {
        for (Map.Entry<Integer, RawBlockKind> entry : fieldKinds.entrySet()) {
            int field = entry.getKey();
            RawBlockKind kind = entry.getValue();
            Variable rawBlock = scope.declareVariable(kind.blockClass, "rawBlock_" + field);
            body.append(rawBlock.set(scope.getVariable("block_" + field).cast(kind.blockClass)));
            scope.declareVariable("rawValues_" + field, body, rawBlock.invoke("getRawValues", kind.arrayClass));
            scope.declareVariable("rawOffset_" + field, body, rawBlock.invoke("getRawValuesOffset", int.class));
            scope.declareVariable("rawValidity_" + field, body, rawBlock.invoke("getRawValueIsValid", long[].class));
        }
    }

    private static BytecodeExpression anyRawValidityNotNull(Map<Integer, RawBlockKind> fieldKinds, Scope scope)
    {
        BytecodeExpression condition = constantFalse();
        for (int field : fieldKinds.keySet()) {
            condition = or(condition, isNotNull(scope.getVariable("rawValidity_" + field)));
        }
        return condition;
    }

    private static BytecodeExpression allRawPositionsValid(Map<Integer, RawBlockKind> fieldKinds, Scope scope, BytecodeExpression position)
    {
        BytecodeExpression condition = constantTrue();
        for (int field : fieldKinds.keySet()) {
            Variable validity = scope.getVariable("rawValidity_" + field);
            Variable rawOffset = scope.getVariable("rawOffset_" + field);
            BytecodeExpression isValid = invokeStatic(Bitmap.class, "isSet", boolean.class, validity, rawOffset, position);
            if (fieldKinds.size() > 1) {
                // With multiple inputs, only some blocks may have nulls; guard each bitmap lookup.
                isValid = or(isNull(validity), isValid);
            }
            condition = and(condition, isValid);
        }
        return condition;
    }

    private static BytecodeExpression readRawValue(int field, RawBlockKind kind, Scope scope, BytecodeExpression position)
    {
        return kind.readValue(scope.getVariable("rawValues_" + field), scope.getVariable("rawOffset_" + field), position);
    }
}
