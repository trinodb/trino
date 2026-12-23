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
import com.google.common.collect.Maps;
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
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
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
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.add;
import static io.airlift.bytecode.expression.BytecodeExpressions.and;
import static io.airlift.bytecode.expression.BytecodeExpressions.bitwiseAnd;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantTrue;
import static io.airlift.bytecode.expression.BytecodeExpressions.inlineIf;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeStatic;
import static io.airlift.bytecode.expression.BytecodeExpressions.isNotNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.isNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThan;
import static io.airlift.bytecode.expression.BytecodeExpressions.not;
import static io.airlift.bytecode.expression.BytecodeExpressions.or;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.sql.gen.BytecodeUtils.fitsJitCompilableMethod;

/**
 * Generates the filterPositionsRange and filterPositionsList methods of a columnar filter.
 * Each input block is unwrapped to its value block once per page. A flat page holds only
 * value blocks, so a row is read at its own position. A mapped page holds a dictionary or
 * run-length encoded block, so a row is read at its position in the value block. A null
 * checked channel feeds an argument that is not nullable, so its null rows are skipped.
 * <pre>
 * if (every block is a value block) {
 *     if (a null checked block may have nulls) {
 *         return flatNullable(...); // for (position) { if (every null checked value is valid) { evaluate(position) } }
 *     }
 *     return flatNonNull(...); // for (position) { evaluate(position) }
 * }
 * if (a null checked block may have nulls) {
 *     return mappedNullable(...); // the flatNullable loop, reading each channel at its value block position
 * }
 * return mappedNonNull(...); // the flatNonNull loop, reading each channel at its value block position
 * </pre>
 * Each loop is a method of its own. The JIT compiles all the hot loops of a method together, and a loop
 * is slower when pages of different shapes make it share the compiled method with another one.
 */
final class ColumnarFilterLoopGenerator
{
    private ColumnarFilterLoopGenerator() {}

    @FunctionalInterface
    interface RowEvaluator
    {
        BytecodeNode evaluate(Scope scope, RowAccess row, Variable result);
    }

    record InputChannel(int field, Type type, Class<? extends ValueBlock> valueBlockClass, Optional<RawBlockKind> rawBlockKind, boolean nullChecked)
    {
        // Raw kinds index the values and the validity words with the same offset
        Variable validityOffset(Scope scope)
        {
            if (rawBlockKind().isPresent()) {
                return scope.getVariable("valuesOffset_" + field);
            }
            return scope.getVariable("validityOffset_" + field);
        }
    }

    static InputChannel inputChannel(Reference reference, Map<Symbol, Integer> layout, boolean nullChecked, CallSiteBinder binder)
    {
        Type type = reference.type();
        return new InputChannel(fieldOf(reference, layout), type, accessibleValueBlockClass(type, binder), RawBlockKind.forType(type), nullChecked);
    }

    // A value block class the generated class cannot load is read through ValueBlock
    private static Class<? extends ValueBlock> accessibleValueBlockClass(Type type, CallSiteBinder binder)
    {
        Class<? extends ValueBlock> valueBlockClass = type.getValueBlockType();
        if (binder.getAccessibleType(valueBlockClass) != valueBlockClass) {
            return ValueBlock.class;
        }
        return valueBlockClass;
    }

    static boolean supportsRawRead(Type type)
    {
        return RawBlockKind.forType(type).isPresent();
    }

    private enum RawBlockKind
    {
        BYTE(byte[].class),
        SHORT(short[].class),
        INT(int[].class),
        LONG(long[].class),
        DOUBLE(long[].class);

        private final Class<?> arrayClass;

        RawBlockKind(Class<?> arrayClass)
        {
            this.arrayClass = arrayClass;
        }

        static Optional<RawBlockKind> forType(Type type)
        {
            if (type instanceof DoubleType) {
                return Optional.of(DOUBLE);
            }
            if (!isRawLongType(type)) {
                return Optional.empty();
            }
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
            return Optional.empty();
        }

        /**
         * Built-in types whose {@code getLong} returns the stored array element.
         */
        private static boolean isRawLongType(Type type)
        {
            return isDirectLongComparisonValidType(type)
                    || type instanceof RealType
                    || (type instanceof TimeWithTimeZoneType timeWithTimeZoneType && timeWithTimeZoneType.isShort())
                    || (type instanceof TimestampWithTimeZoneType timestampWithTimeZoneType && timestampWithTimeZoneType.isShort())
                    || type instanceof IntervalYearMonthType
                    || (type instanceof IntervalDayTimeType intervalDayTimeType && intervalDayTimeType.isShort());
        }

        BytecodeExpression readValue(Variable rawValues, Variable rawValuesOffset, BytecodeExpression position)
        {
            BytecodeExpression element = rawValues.getElement(add(rawValuesOffset, position));
            return switch (this) {
                case BYTE, SHORT, INT -> element.cast(long.class);
                case LONG -> element;
                case DOUBLE -> invokeStatic(Double.class, "longBitsToDouble", double.class, element);
            };
        }
    }

    /**
     * Accessors for the inputs of the current row.
     */
    static final class RowAccess
    {
        private final Scope scope;
        private final Map<Integer, InputChannel> channels;
        private final Variable position;
        private final boolean mapped;

        private RowAccess(Scope scope, List<InputChannel> channels, Variable position, boolean mapped)
        {
            this.scope = scope;
            this.channels = Maps.uniqueIndex(channels, InputChannel::field);
            this.position = position;
            this.mapped = mapped;
        }

        BytecodeExpression rawValue(int field)
        {
            RawBlockKind kind = channels.get(field).rawBlockKind().orElseThrow();
            return kind.readValue(scope.getVariable("values_" + field), scope.getVariable("valuesOffset_" + field), valuePosition(field));
        }

        BytecodeExpression rawValueIsNull(int field)
        {
            Variable validity = scope.getVariable("validity_" + field);
            return and(
                    isNotNull(validity),
                    not(invokeStatic(Bitmap.class, "isSet", boolean.class, validity, channels.get(field).validityOffset(scope), valuePosition(field))));
        }

        BytecodeExpression valueBlock(int field)
        {
            return scope.getVariable("valueBlock_" + field);
        }

        BytecodeExpression valuePosition(int field)
        {
            if (mapped) {
                return scope.getVariable("valuePosition_" + field);
            }
            return position;
        }
    }

    static int fieldOf(Reference reference, Map<Symbol, Integer> layout)
    {
        Integer field = layout.get(Symbol.from(reference));
        checkState(field != null, "Reference not in layout: %s", reference.name());
        return field;
    }

    static List<InputChannel> inputChannels(List<? extends Expression> arguments, Map<Symbol, Integer> layout, List<Boolean> argumentNullable, CallSiteBinder binder)
    {
        Map<Integer, InputChannel> channels = new LinkedHashMap<>();
        for (int i = 0; i < arguments.size(); i++) {
            if (!(arguments.get(i) instanceof Reference reference)) {
                continue;
            }
            int field = fieldOf(reference, layout);
            boolean nullChecked = !argumentNullable.get(i);
            InputChannel existing = channels.get(field);
            if (existing != null) {
                nullChecked = nullChecked || existing.nullChecked();
            }
            channels.put(field, inputChannel(reference, layout, nullChecked, binder));
        }
        return ImmutableList.copyOf(channels.values());
    }

    static void generateFilterMethods(
            ClassDefinition classDefinition,
            List<InputChannel> channels,
            BiConsumer<Scope, BytecodeBlock> setup,
            RowEvaluator evaluator)
    {
        generateFilterMethod(classDefinition, false, channels, setup, evaluator);
        generateFilterMethod(classDefinition, true, channels, setup, evaluator);
    }

    private static void generateFilterMethod(
            ClassDefinition classDefinition,
            boolean positionsList,
            List<InputChannel> channels,
            BiConsumer<Scope, BytecodeBlock> setup,
            RowEvaluator evaluator)
    {
        FilterParameters parameters = FilterParameters.create(positionsList);
        MethodDefinition method = classDefinition.declareMethod(a(PUBLIC), parameters.methodName(), type(int.class), parameters.all());
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();

        for (InputChannel channel : channels) {
            declareBlockVariable(channel, parameters.page(), scope, body);
        }

        // Value blocks are read at the row position. Dictionary and run-length encoded blocks are read at the position of the row in the value block.
        body.append(new IfStatement()
                .condition(allBlocksFlat(channels, scope))
                .ifTrue(callLoopMethod(classDefinition, method, parameters, false, channels, setup, evaluator))
                .ifFalse(callLoopMethod(classDefinition, method, parameters, true, channels, setup, evaluator)));
        checkMethodSize(body, scope);
    }

    private static BytecodeNode callLoopMethod(
            ClassDefinition classDefinition,
            MethodDefinition caller,
            FilterParameters parameters,
            boolean mapped,
            List<InputChannel> channels,
            BiConsumer<Scope, BytecodeBlock> setup,
            RowEvaluator evaluator)
    {
        MethodDefinition nonNullLoop = generateLoopMethod(classDefinition, parameters, mapped, Optional.empty(), channels, setup, evaluator);
        BytecodeNode callNonNullLoop = caller.getThis().invoke(nonNullLoop, parameters.all()).ret();
        Optional<BytecodeExpression> mayHaveNull = mayHaveNull(channels, caller.getScope());
        if (mayHaveNull.isEmpty()) {
            return callNonNullLoop;
        }
        MethodDefinition nullableLoop = generateLoopMethod(classDefinition, parameters, mapped, Optional.of(nonNullLoop), channels, setup, evaluator);
        return new IfStatement()
                .condition(mayHaveNull.get())
                .ifTrue(caller.getThis().invoke(nullableLoop, parameters.all()).ret())
                .ifFalse(callNonNullLoop);
    }

    private static MethodDefinition generateLoopMethod(
            ClassDefinition classDefinition,
            FilterParameters parameters,
            boolean mapped,
            Optional<MethodDefinition> nonNullLoop,
            List<InputChannel> channels,
            BiConsumer<Scope, BytecodeBlock> setup,
            RowEvaluator evaluator)
    {
        // The nullable loop is generated with the loop to use when there turns out to be nothing to check
        boolean nullable = nonNullLoop.isPresent();
        String name = parameters.methodName() + (mapped ? "Mapped" : "Flat") + (nullable ? "Nullable" : "NonNull");
        MethodDefinition method = classDefinition.declareMethod(a(PRIVATE), name, type(int.class), parameters.all());
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();

        for (InputChannel channel : channels) {
            declareBlockVariable(channel, parameters.page(), scope, body);
            declareValueVariables(channel, nullable, scope, body);
            if (nullable && channel.nullChecked() && hasSingleNullCheckedChannel(channels)) {
                // A block may report that it may have nulls and still have no validity bitmap
                body.append(new IfStatement()
                        .condition(isNull(scope.getVariable("validity_" + channel.field())))
                        .ifTrue(method.getThis().invoke(nonNullLoop.get(), parameters.all()).ret()));
            }
            if (mapped) {
                declarePositionMapping(channel, nullable, scope, body);
            }
        }
        setup.accept(scope, body);

        Variable outputPositionsCount = scope.declareVariable("outputPositionsCount", body, constantInt(0));
        Variable end = scope.declareVariable("end", body, add(parameters.offset(), parameters.size()));
        Variable position = scope.declareVariable(int.class, "position");
        Variable result = scope.declareVariable(boolean.class, "result");

        Variable loopVariable = position;
        BytecodeBlock loopBody = new BytecodeBlock();
        if (parameters.activePositions().isPresent()) {
            loopVariable = scope.declareVariable(int.class, "index");
            loopBody.append(position.set(parameters.activePositions().get().getElement(loopVariable)));
        }
        if (mapped) {
            for (InputChannel channel : channels) {
                loopBody.append(setValuePosition(channel, scope, position));
            }
        }

        RowAccess row = new RowAccess(scope, channels, position, mapped);
        BytecodeBlock evaluateAndRecord = new BytecodeBlock()
                .append(evaluator.evaluate(scope, row, result))
                .append(updateOutputPositions(result, position, parameters.outputPositions(), outputPositionsCount));
        if (nullable) {
            loopBody.append(new IfStatement()
                    .condition(rowValid(channels, scope, row))
                    .ifTrue(evaluateAndRecord));
        }
        else {
            loopBody.append(evaluateAndRecord);
        }

        body.append(new ForLoop(name)
                .initialize(loopVariable.set(parameters.offset()))
                .condition(lessThan(loopVariable, end))
                .update(loopVariable.increment())
                .body(loopBody));
        body.append(outputPositionsCount.ret());
        checkMethodSize(body, scope);
        return method;
    }

    // Fall back to row-wise evaluation when a generated method is too large to JIT compile or define
    private static void checkMethodSize(BytecodeBlock body, Scope scope)
    {
        if (!fitsJitCompilableMethod(body, scope)) {
            throw new FilterMethodTooLargeException();
        }
    }

    private record FilterParameters(Parameter session, Parameter outputPositions, Optional<Parameter> activePositions, Parameter offset, Parameter size, Parameter page)
    {
        static FilterParameters create(boolean positionsList)
        {
            return new FilterParameters(
                    arg("session", ConnectorSession.class),
                    arg("outputPositions", int[].class),
                    positionsList ? Optional.of(arg("activePositions", int[].class)) : Optional.empty(),
                    arg("offset", int.class),
                    arg("size", int.class),
                    arg("page", SourcePage.class));
        }

        String methodName()
        {
            return activePositions.isPresent() ? "filterPositionsList" : "filterPositionsRange";
        }

        List<Parameter> all()
        {
            ImmutableList.Builder<Parameter> parameters = ImmutableList.builder();
            parameters.add(session, outputPositions);
            activePositions.ifPresent(parameters::add);
            return parameters.add(offset, size, page).build();
        }
    }

    private static void declareBlockVariable(InputChannel channel, Parameter page, Scope scope, BytecodeBlock body)
    {
        scope.declareVariable("block_" + channel.field(), body, page.invoke("getBlock", Block.class, constantInt(channel.field())));
    }

    private static void declareValueVariables(InputChannel channel, boolean nullable, Scope scope, BytecodeBlock body)
    {
        int field = channel.field();
        Class<? extends ValueBlock> valueBlockClass = channel.valueBlockClass();
        Variable valueBlock = scope.declareVariable(
                "valueBlock_" + field,
                body,
                scope.getVariable("block_" + field).invoke("getUnderlyingValueBlock", ValueBlock.class).cast(valueBlockClass));

        Optional<RawBlockKind> rawBlockKind = channel.rawBlockKind();
        if (rawBlockKind.isPresent()) {
            scope.declareVariable("values_" + field, body, valueBlock.invoke("getRawValues", rawBlockKind.get().arrayClass));
            scope.declareVariable("valuesOffset_" + field, body, valueBlock.invoke("getRawValuesOffset", int.class));
            scope.declareVariable("validity_" + field, body, valueBlock.invoke("getRawValueIsValid", long[].class));
        }
        else if (nullable && channel.nullChecked()) {
            Variable bitmap = scope.declareVariable(
                    "bitmap_" + field,
                    body,
                    valueBlock.invoke("getValidityBitmap", Optional.class)
                            .invoke("orElse", Object.class, constantNull(Object.class))
                            .cast(Bitmap.class));
            Variable validity = scope.declareVariable(long[].class, "validity_" + field);
            Variable validityOffset = scope.declareVariable(int.class, "validityOffset_" + field);
            body.append(new IfStatement()
                    .condition(isNull(bitmap))
                    .ifTrue(new BytecodeBlock()
                            .append(validity.set(constantNull(long[].class)))
                            .append(validityOffset.set(constantInt(0))))
                    .ifFalse(new BytecodeBlock()
                            .append(validity.set(bitmap.invoke("getRawWords", long[].class)))
                            .append(validityOffset.set(bitmap.invoke("getRawBitOffset", int.class)))));
        }
    }

    private static void declarePositionMapping(InputChannel channel, boolean nullable, Scope scope, BytecodeBlock body)
    {
        int field = channel.field();
        Variable block = scope.getVariable("block_" + field);
        Variable ids = scope.declareVariable(int[].class, "ids_" + field);
        Variable idsOffset = scope.declareVariable(int.class, "idsOffset_" + field);
        Variable positionMask = scope.declareVariable(int.class, "positionMask_" + field);
        scope.declareVariable(int.class, "valuePosition_" + field);
        // The mask keeps the row position for a value block and zeroes it for a run-length encoded block
        BytecodeBlock runLengthEncoded = new BytecodeBlock().append(positionMask.set(constantInt(0)));
        if (nullable && channel.nullChecked()) {
            // A null run-length encoded value has no matching rows, and a non-null one needs no row checks
            Variable validity = scope.getVariable("validity_" + field);
            runLengthEncoded.append(new IfStatement()
                    .condition(isNotNull(validity))
                    .ifTrue(new IfStatement()
                            .condition(invokeStatic(Bitmap.class, "isSet", boolean.class, validity, channel.validityOffset(scope), constantInt(0)))
                            .ifTrue(validity.set(constantNull(long[].class)))
                            .ifFalse(constantInt(0).ret())));
        }
        body.append(new IfStatement()
                .condition(block.instanceOf(DictionaryBlock.class))
                .ifTrue(new BytecodeBlock()
                        .append(ids.set(block.cast(DictionaryBlock.class).invoke("getRawIds", int[].class)))
                        .append(idsOffset.set(block.cast(DictionaryBlock.class).invoke("getRawIdsOffset", int.class)))
                        .append(positionMask.set(constantInt(0))))
                .ifFalse(new BytecodeBlock()
                        .append(ids.set(constantNull(int[].class)))
                        .append(idsOffset.set(constantInt(0)))
                        .append(new IfStatement()
                                .condition(block.instanceOf(ValueBlock.class))
                                .ifTrue(positionMask.set(constantInt(-1)))
                                .ifFalse(runLengthEncoded))));
    }

    private static BytecodeNode setValuePosition(InputChannel channel, Scope scope, Variable position)
    {
        int field = channel.field();
        Variable ids = scope.getVariable("ids_" + field);
        Variable valuePosition = scope.getVariable("valuePosition_" + field);
        return valuePosition.set(inlineIf(
                isNotNull(ids),
                ids.getElement(add(scope.getVariable("idsOffset_" + field), position)),
                bitwiseAnd(position, scope.getVariable("positionMask_" + field))));
    }

    private static BytecodeBlock updateOutputPositions(Variable result, Variable position, Parameter outputPositions, Variable outputPositionsCount)
    {
        return new BytecodeBlock()
                .append(outputPositions.setElement(outputPositionsCount, position))
                .append(outputPositionsCount.set(
                        add(outputPositionsCount, inlineIf(result, constantInt(1), constantInt(0)))));
    }

    private static BytecodeExpression allBlocksFlat(List<InputChannel> channels, Scope scope)
    {
        BytecodeExpression condition = constantTrue();
        for (InputChannel channel : channels) {
            condition = and(condition, scope.getVariable("block_" + channel.field()).instanceOf(ValueBlock.class));
        }
        return condition;
    }

    // Empty when no channel is null checked
    private static Optional<BytecodeExpression> mayHaveNull(List<InputChannel> channels, Scope scope)
    {
        return channels.stream()
                .filter(InputChannel::nullChecked)
                .map(channel -> scope.getVariable("block_" + channel.field()).invoke("mayHaveNull", boolean.class))
                .reduce((left, right) -> or(left, right));
    }

    private static boolean hasSingleNullCheckedChannel(List<InputChannel> channels)
    {
        return channels.stream()
                .filter(InputChannel::nullChecked)
                .count() == 1;
    }

    private static BytecodeExpression rowValid(List<InputChannel> channels, Scope scope, RowAccess row)
    {
        boolean singleNullCheckedChannel = hasSingleNullCheckedChannel(channels);
        BytecodeExpression condition = constantTrue();
        for (InputChannel channel : channels) {
            if (!channel.nullChecked()) {
                continue;
            }
            int field = channel.field();
            Variable validity = scope.getVariable("validity_" + field);
            BytecodeExpression valid = invokeStatic(Bitmap.class, "isSet", boolean.class, validity, channel.validityOffset(scope), row.valuePosition(field));
            // A single null checked channel without a validity bitmap was sent to the non-null loop
            if (!singleNullCheckedChannel) {
                valid = or(isNull(validity), valid);
            }
            condition = and(condition, valid);
        }
        return condition;
    }
}
