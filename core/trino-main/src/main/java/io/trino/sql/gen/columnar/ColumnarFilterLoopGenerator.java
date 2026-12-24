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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.BytecodeExpressions;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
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
import java.util.function.BiFunction;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.util.CompilerUtils.accessibleType;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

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

    record RowContext<T>(Variable thisVariable, Parameter session, T setup) {}

    @FunctionalInterface
    interface RowEvaluator<T>
    {
        CodeBlock evaluate(RowContext<T> context, RowAccess row, Variable result);
    }

    record InputChannel(int field, Type type, Class<? extends ValueBlock> valueBlockClass, Optional<RawBlockKind> rawBlockKind, boolean nullChecked)
    {
        boolean isIntWidthRaw()
        {
            return rawBlockKind.map(RawBlockKind::isIntWidth).orElse(false);
        }
    }

    private record ChannelVariables(
            InputChannel channel,
            Variable block,
            Variable valueBlock,
            @Nullable Variable values,
            @Nullable Variable valuesOffset,
            @Nullable Variable validity,
            @Nullable Variable validityOffset)
    {
        // Raw kinds index the values and the validity words with the same offset
        Variable effectiveValidityOffset()
        {
            if (channel.rawBlockKind().isPresent()) {
                return requireNonNull(valuesOffset, "valuesOffset is null");
            }
            return requireNonNull(validityOffset, "validityOffset is null");
        }
    }

    private record MappedChannelVariables(
            Variable ids,
            Variable idsOffset,
            Variable positionMask,
            Variable valuePosition) {}

    static InputChannel inputChannel(Reference reference, Map<Symbol, Integer> layout, boolean nullChecked)
    {
        Type type = reference.type();
        return new InputChannel(fieldOf(reference, layout), type, accessibleValueBlockClass(type), RawBlockKind.forType(type), nullChecked);
    }

    // A value block class the generated class cannot load is read through ValueBlock
    private static Class<? extends ValueBlock> accessibleValueBlockClass(Type type)
    {
        Class<? extends ValueBlock> valueBlockClass = type.getValueBlockType();
        if (accessibleType(valueBlockClass) != valueBlockClass) {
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

        boolean isIntWidth()
        {
            return switch (this) {
                case BYTE, SHORT, INT -> true;
                case LONG, DOUBLE -> false;
            };
        }

        BytecodeExpression readValue(Variable rawValues, Variable rawValuesOffset, BytecodeExpression position)
        {
            BytecodeExpression element = rawValues.getElement(rawValuesOffset.add(position));
            return switch (this) {
                case BYTE, SHORT, INT -> element.cast(long.class);
                case LONG -> element;
                case DOUBLE -> invokeStatic(Double.class, "longBitsToDouble", double.class, element);
            };
        }

        BytecodeExpression readIntValue(Variable rawValues, Variable rawValuesOffset, BytecodeExpression position)
        {
            BytecodeExpression element = rawValues.getElement(rawValuesOffset.add(position));
            return switch (this) {
                case BYTE, SHORT -> element.cast(int.class);
                case INT -> element;
                case LONG, DOUBLE -> throw new IllegalStateException("Not an int-width raw block: " + this);
            };
        }
    }

    /**
     * Accessors for the inputs of the current row.
     */
    static final class RowAccess
    {
        private final Map<Integer, ChannelVariables> channels;
        private final Map<Integer, MappedChannelVariables> mappedChannels;
        private final Variable position;

        private RowAccess(List<ChannelVariables> channels, Map<Integer, MappedChannelVariables> mappedChannels, Variable position)
        {
            this.channels = Maps.uniqueIndex(channels, channel -> channel.channel().field());
            this.mappedChannels = mappedChannels;
            this.position = position;
        }

        BytecodeExpression rawValue(int field)
        {
            ChannelVariables channel = requireNonNull(channels.get(field), "channel not found: " + field);
            RawBlockKind kind = channel.channel().rawBlockKind().orElseThrow();
            return kind.readValue(
                    requireNonNull(channel.values(), "values is null"),
                    requireNonNull(channel.valuesOffset(), "valuesOffset is null"),
                    valuePosition(field));
        }

        BytecodeExpression rawIntValue(int field)
        {
            ChannelVariables channel = requireNonNull(channels.get(field), "channel not found: " + field);
            RawBlockKind kind = channel.channel().rawBlockKind().orElseThrow();
            return kind.readIntValue(
                    requireNonNull(channel.values(), "values is null"),
                    requireNonNull(channel.valuesOffset(), "valuesOffset is null"),
                    valuePosition(field));
        }

        BytecodeExpression rawValueIsNull(int field)
        {
            ChannelVariables channel = requireNonNull(channels.get(field), "channel not found: " + field);
            Variable validity = requireNonNull(channel.validity(), "validity is null");
            return validity.isNotNull().and(
                    invokeStatic(Bitmap.class, "isSet", boolean.class, validity, channel.effectiveValidityOffset(), valuePosition(field)).not());
        }

        BytecodeExpression valueBlock(int field)
        {
            return requireNonNull(channels.get(field), "channel not found: " + field).valueBlock();
        }

        BytecodeExpression valuePosition(int field)
        {
            MappedChannelVariables mapped = mappedChannels.get(field);
            if (mapped != null) {
                return mapped.valuePosition();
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

    static List<InputChannel> inputChannels(List<? extends Expression> arguments, Map<Symbol, Integer> layout, List<Boolean> argumentNullable)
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
            channels.put(field, inputChannel(reference, layout, nullChecked));
        }
        return ImmutableList.copyOf(channels.values());
    }

    static void generateFilterMethods(
            ClassDefinition classDefinition,
            List<InputChannel> channels,
            RowEvaluator<Void> evaluator)
    {
        generateFilterMethods(classDefinition, channels, (_, _) -> null, evaluator);
    }

    static <T> void generateFilterMethods(
            ClassDefinition classDefinition,
            List<InputChannel> channels,
            BiFunction<Variable, CodeBlock.Builder, T> setup,
            RowEvaluator<T> evaluator)
    {
        generateFilterMethod(classDefinition, false, channels, setup, evaluator);
        generateFilterMethod(classDefinition, true, channels, setup, evaluator);
    }

    private static <T> void generateFilterMethod(
            ClassDefinition classDefinition,
            boolean positionsList,
            List<InputChannel> channels,
            BiFunction<Variable, CodeBlock.Builder, T> setup,
            RowEvaluator<T> evaluator)
    {
        FilterParameters parameters = FilterParameters.create(positionsList);
        MethodDefinition method = classDefinition.method(parameters.methodName(), int.class, parameters.allParameters())
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        Map<Integer, Variable> blocks = new LinkedHashMap<>();
        for (InputChannel channel : channels) {
            blocks.put(channel.field(), body.declare("block_" + channel.field(), parameters.page().invoke("getBlock", Block.class, constantInt(channel.field()))));
        }

        // Value blocks are read at the row position. Dictionary and run-length encoded blocks are read at the position of the row in the value block.
        if (channels.isEmpty()) {
            body.append(generateAndCallLoopMethods(classDefinition, method, parameters, positionsList, false, channels, blocks, setup, evaluator));
        }
        else {
            body.append(IfStatement.builder()
                    .condition(allBlocksFlat(blocks))
                    .then(generateAndCallLoopMethods(classDefinition, method, parameters, positionsList, false, channels, blocks, setup, evaluator))
                    .otherwise(generateAndCallLoopMethods(classDefinition, method, parameters, positionsList, true, channels, blocks, setup, evaluator))
                    .build());
        }
    }

    private static <T> Statement generateAndCallLoopMethods(
            ClassDefinition classDefinition,
            MethodDefinition caller,
            FilterParameters callerParameters,
            boolean positionsList,
            boolean mapped,
            List<InputChannel> channels,
            Map<Integer, Variable> blocks,
            BiFunction<Variable, CodeBlock.Builder, T> setup,
            RowEvaluator<T> evaluator)
    {
        MethodDefinition nonNullLoop = generateLoopMethod(classDefinition, positionsList, mapped, false, channels, setup, evaluator);
        CodeBlock callNonNullLoop = blockBuilder()
                .ret(caller.thisVariable().invoke(nonNullLoop, callerParameters.allArguments()))
                .build();
        Optional<BytecodeExpression> mayHaveNull = mayHaveNull(channels, blocks);
        if (mayHaveNull.isEmpty()) {
            return callNonNullLoop;
        }
        MethodDefinition nullableLoop = generateLoopMethod(classDefinition, positionsList, mapped, true, channels, setup, evaluator);
        CodeBlock callNullableLoop = blockBuilder()
                .ret(caller.thisVariable().invoke(nullableLoop, callerParameters.allArguments()))
                .build();
        return IfStatement.builder()
                .condition(mayHaveNull.get())
                .then(callNullableLoop)
                .otherwise(callNonNullLoop)
                .build();
    }

    private static <T> MethodDefinition generateLoopMethod(
            ClassDefinition classDefinition,
            boolean positionsList,
            boolean mapped,
            boolean nullable,
            List<InputChannel> channels,
            BiFunction<Variable, CodeBlock.Builder, T> setup,
            RowEvaluator<T> evaluator)
    {
        FilterParameters parameters = FilterParameters.create(positionsList);
        String name = parameters.methodName() + (mapped ? "Mapped" : "Flat") + (nullable ? "Nullable" : "NonNull");
        MethodDefinition method = classDefinition.method(name, int.class, parameters.allParameters())
                .access(PRIVATE);
        CodeBlock.Builder body = method.body();

        ImmutableList.Builder<ChannelVariables> channelVariablesBuilder = ImmutableList.builderWithExpectedSize(channels.size());
        Map<Integer, MappedChannelVariables> mappedChannels = mapped ? new LinkedHashMap<>() : ImmutableMap.of();
        for (InputChannel channel : channels) {
            ChannelVariables channelVariables = declareChannelVariables(channel, nullable, parameters.page(), body);
            channelVariablesBuilder.add(channelVariables);
            if (mapped) {
                mappedChannels.put(channel.field(), declarePositionMapping(channelVariables, nullable, body));
            }
        }
        List<ChannelVariables> channelVariables = channelVariablesBuilder.build();
        T setupState = setup.apply(method.thisVariable(), body);
        RowContext<T> context = new RowContext<>(method.thisVariable(), parameters.session(), setupState);

        Variable outputPositionsCount = body.declare("outputPositionsCount", constantInt(0));
        Variable end = body.declare("end", parameters.offset().add(parameters.size()));
        Variable position = body.declare(int.class, "position");
        Variable result = body.declare(boolean.class, "result");

        Variable loopVariable = position;
        CodeBlock.Builder loopBody = blockBuilder();
        if (parameters.activePositions().isPresent()) {
            loopVariable = body.declare(int.class, "index");
            loopBody.append(position.set(parameters.activePositions().get().getElement(loopVariable)));
        }
        if (mapped) {
            for (ChannelVariables channel : channelVariables) {
                loopBody.append(setValuePosition(mappedChannels.get(channel.channel().field()), position));
            }
        }

        RowAccess row = new RowAccess(channelVariables, mappedChannels, position);
        CodeBlock evaluateAndRecord = block(
                evaluator.evaluate(context, row, result),
                updateOutputPositions(result, position, parameters.outputPositions(), outputPositionsCount));
        if (nullable) {
            loopBody.append(IfStatement.builder()
                    .condition(rowValid(channelVariables, row))
                    .then(evaluateAndRecord)
                    .build());
        }
        else {
            loopBody.append(evaluateAndRecord);
        }

        body.append(ForLoop.builder()
                .description(name)
                .initialize(loopVariable.set(parameters.offset()))
                .condition(loopVariable.lessThan(end))
                .update(loopVariable.increment())
                .body(loopBody.build())
                .build());
        body.ret(outputPositionsCount);
        return method;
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

        Parameter[] allParameters()
        {
            if (activePositions.isPresent()) {
                return new Parameter[] {session, outputPositions, activePositions.get(), offset, size, page};
            }
            return new Parameter[] {session, outputPositions, offset, size, page};
        }

        BytecodeExpression[] allArguments()
        {
            return allParameters();
        }
    }

    private static ChannelVariables declareChannelVariables(InputChannel channel, boolean nullable, Parameter page, CodeBlock.Builder body)
    {
        int field = channel.field();
        Class<? extends ValueBlock> valueBlockClass = channel.valueBlockClass();
        Variable block = body.declare("block_" + field, page.invoke("getBlock", Block.class, constantInt(field)));
        Variable valueBlock = body.declare(
                "valueBlock_" + field,
                block.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(valueBlockClass));

        Variable values = null;
        Variable valuesOffset = null;
        Variable validity = null;
        Variable validityOffset = null;
        Optional<RawBlockKind> rawBlockKind = channel.rawBlockKind();
        if (rawBlockKind.isPresent()) {
            values = body.declare("values_" + field, valueBlock.invoke("getRawValues", rawBlockKind.get().arrayClass));
            valuesOffset = body.declare("valuesOffset_" + field, valueBlock.invoke("getRawValuesOffset", int.class));
            validity = body.declare("validity_" + field, valueBlock.invoke("getRawValueIsValid", long[].class));
        }
        else if (nullable && channel.nullChecked()) {
            if (valueBlockClass == VariableWidthBlock.class) {
                validity = body.declare("validity_" + field, valueBlock.invoke("getRawValueIsValid", long[].class));
                validityOffset = body.declare("validityOffset_" + field, valueBlock.invoke("getRawArrayBase", int.class));
            }
            else {
                validity = body.declare("validity_" + field, constantNull(long[].class));
                validityOffset = body.declare("validityOffset_" + field, constantInt(0));
                CodeBlock.Builder loadBitmap = blockBuilder();
                Variable bitmap = loadBitmap.declare(
                        "bitmap_" + field,
                        valueBlock.invoke("getValidityBitmap", Optional.class)
                                .invoke("orElse", Object.class, constantNull(Object.class))
                                .cast(Bitmap.class));
                loadBitmap.append(IfStatement.builder()
                        .condition(bitmap.isNotNull())
                        .then(block(
                                validity.set(bitmap.invoke("getRawWords", long[].class)),
                                validityOffset.set(bitmap.invoke("getRawBitOffset", int.class))))
                        .build());
                body.append(IfStatement.builder()
                        .condition(valueBlock.invoke("mayHaveNull", boolean.class))
                        .then(loadBitmap.build())
                        .build());
            }
        }
        return new ChannelVariables(channel, block, valueBlock, values, valuesOffset, validity, validityOffset);
    }

    private static MappedChannelVariables declarePositionMapping(ChannelVariables channelVariables, boolean nullable, CodeBlock.Builder body)
    {
        InputChannel channel = channelVariables.channel();
        int field = channel.field();
        Variable block = channelVariables.block();
        Variable ids = body.declare(int[].class, "ids_" + field);
        Variable idsOffset = body.declare(int.class, "idsOffset_" + field);
        Variable positionMask = body.declare(int.class, "positionMask_" + field);
        Variable valuePosition = body.declare(int.class, "valuePosition_" + field);

        // The mask keeps the row position for a value block and zeroes it for a run-length encoded block
        CodeBlock.Builder runLengthEncoded = blockBuilder()
                .append(positionMask.set(constantInt(0)));
        if (nullable && channel.nullChecked()) {
            // A null run-length encoded value has no matching rows, and a non-null one needs no row checks
            Variable validity = requireNonNull(channelVariables.validity(), "validity is null");
            runLengthEncoded.append(IfStatement.builder()
                    .condition(validity.isNotNull())
                    .then(IfStatement.builder()
                            .condition(invokeStatic(Bitmap.class, "isSet", boolean.class, validity, channelVariables.effectiveValidityOffset(), constantInt(0)))
                            .then(validity.set(constantNull(long[].class)))
                            .otherwise(blockBuilder().ret(constantInt(0)).build())
                            .build())
                    .build());
        }

        CodeBlock.Builder dictionaryBranch = blockBuilder();
        Variable dictionaryBlock = dictionaryBranch.declare("dictionaryBlock_" + field, block.cast(DictionaryBlock.class));
        dictionaryBranch
                .append(ids.set(dictionaryBlock.invoke("getRawIds", int[].class)))
                .append(idsOffset.set(dictionaryBlock.invoke("getRawIdsOffset", int.class)))
                .append(positionMask.set(constantInt(0)));

        body.append(IfStatement.builder()
                .condition(block.instanceOf(DictionaryBlock.class))
                .then(dictionaryBranch.build())
                .otherwise(block(
                        ids.set(constantNull(int[].class)),
                        idsOffset.set(constantInt(0)),
                        IfStatement.builder()
                                .condition(block.instanceOf(ValueBlock.class))
                                .then(positionMask.set(constantInt(-1)))
                                .otherwise(runLengthEncoded.build())
                                .build()))
                .build());

        return new MappedChannelVariables(ids, idsOffset, positionMask, valuePosition);
    }

    private static BytecodeExpression setValuePosition(MappedChannelVariables mapped, Variable position)
    {
        return mapped.valuePosition().set(inlineIf(
                mapped.ids().isNotNull(),
                mapped.ids().getElement(mapped.idsOffset().add(position)),
                position.bitwiseAnd(mapped.positionMask())));
    }

    private static CodeBlock updateOutputPositions(Variable result, Variable position, Parameter outputPositions, Variable outputPositionsCount)
    {
        return block(
                outputPositions.setElement(outputPositionsCount, position),
                outputPositionsCount.set(
                        outputPositionsCount.add(inlineIf(result, constantInt(1), constantInt(0)))));
    }

    private static BytecodeExpression allBlocksFlat(Map<Integer, Variable> blocks)
    {
        return blocks.values().stream()
                .map(block -> block.instanceOf(ValueBlock.class))
                .reduce(BytecodeExpression::and)
                .orElseGet(BytecodeExpressions::constantTrue);
    }

    // Empty when no channel is null checked
    private static Optional<BytecodeExpression> mayHaveNull(List<InputChannel> channels, Map<Integer, Variable> blocks)
    {
        return channels.stream()
                .filter(InputChannel::nullChecked)
                .map(channel -> requireNonNull(blocks.get(channel.field()), "block not found: " + channel.field()).invoke("mayHaveNull", boolean.class))
                .reduce(BytecodeExpression::or);
    }

    private static BytecodeExpression rowValid(List<ChannelVariables> channels, RowAccess row)
    {
        return channels.stream()
                .filter(channel -> channel.channel().nullChecked())
                .map(channel -> {
                    int field = channel.channel().field();
                    Variable validity = requireNonNull(channel.validity(), "validity is null");
                    BytecodeExpression valid = invokeStatic(
                            Bitmap.class,
                            "isSet",
                            boolean.class,
                            validity,
                            channel.effectiveValidityOffset(),
                            row.valuePosition(field));
                    return validity.isNull().or(valid);
                })
                .reduce(BytecodeExpression::and)
                .orElseGet(BytecodeExpressions::constantTrue);
    }
}
