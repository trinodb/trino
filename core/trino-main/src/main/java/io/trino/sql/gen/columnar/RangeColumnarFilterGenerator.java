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
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.operator.project.InputChannels;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.ClassTemplateCache.Bindings;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.InputChannel;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowEvaluator;
import io.trino.sql.gen.columnar.SameColumnRange.Range;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;

import java.util.Map;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstance;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.generateFilterMethods;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.inputChannel;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.supportsRawRead;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

/**
 * Generates a columnar filter for a lower and upper bound on a single direct-long-comparable column.
 * <p>
 * Bounds are normalized to inclusive {@code [min, max]} in the constructor (short-circuiting empty ranges),
 * and each position that passes the null check is tested with a single shifted signed comparison:
 * {@code (value + (MIN_VALUE - min)) <= (max + (MIN_VALUE - min))}, in {@code int} width for byte/short/int-backed
 * columns and {@code long} width for long-backed columns.
 */
final class RangeColumnarFilterGenerator
{
    private final Map<Symbol, Integer> layout;

    private record Bounds(Variable bias, Variable limit) {}

    RangeColumnarFilterGenerator(Range range, Map<Symbol, Integer> layout)
    {
        requireNonNull(range, "range is null");
        this.layout = requireNonNull(layout, "layout is null");
        checkState(supportsRawRead(range.reference().type()), "Range type is not read from raw arrays: %s", range.reference().type());
    }

    public Class<? extends ColumnarFilter> generateColumnarFilter(ClassTemplateCache<ColumnarFilter> templates, Expression filter)
    {
        return createClassInstance(templates, filter, this::defineFilterClass);
    }

    private ClassDefinition defineFilterClass(Expression filter, Bindings bindings)
    {
        Range range = requireNonNull(SameColumnRange.matchFusedRange(filter), "filter is not a fused range: " + filter);
        String name = ColumnarFilter.class.getSimpleName() + "_range_" + range.reference().type().getBaseName();
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc(name))
                .access(PUBLIC, FINAL)
                .addInterface(ColumnarFilter.class);

        FieldDefinition inputChannelsField = generateGetInputChannels(classDefinition);
        InputChannel channel = inputChannel(range.reference(), layout, true);
        boolean intWidth = channel.isIntWidthRaw();
        Class<?> boundType = intWidth ? int.class : long.class;

        // Precomputed in the constructor and stored in instance fields so C2 keeps bias and limit
        // in loop-invariant registers instead of rematerializing 64-bit constants inside the hot loop.
        FieldDefinition emptyField = classDefinition.field("empty", boolean.class)
                .access(PRIVATE, FINAL)
                .build();
        FieldDefinition biasField = classDefinition.field("bias", boundType)
                .access(PRIVATE, FINAL)
                .build();
        FieldDefinition limitField = classDefinition.field("limit", boundType)
                .access(PRIVATE, FINAL)
                .build();

        RowEvaluator<Bounds> evaluator;
        if (intWidth) {
            evaluator = (context, row, result) -> block(result.set(
                    row.rawIntValue(channel.field()).add(context.setup().bias())
                            .lessThanOrEqual(context.setup().limit())));
        }
        else {
            evaluator = (context, row, result) -> block(result.set(
                    row.rawValue(channel.field()).add(context.setup().bias())
                            .lessThanOrEqual(context.setup().limit())));
        }

        generateFilterMethods(
                classDefinition,
                ImmutableList.of(channel),
                (thisVariable, body) -> loadBounds(thisVariable, body, emptyField, biasField, limitField),
                evaluator);

        generateConstructor(classDefinition, range, bindings, inputChannelsField, emptyField, biasField, limitField, intWidth);
        return classDefinition;
    }

    private static Bounds loadBounds(
            Variable thisVariable,
            CodeBlock.Builder body,
            FieldDefinition emptyField,
            FieldDefinition biasField,
            FieldDefinition limitField)
    {
        body.append(IfStatement.builder()
                .condition(thisVariable.getField(emptyField))
                .then(blockBuilder().ret(constantInt(0)).build())
                .build());
        Variable bias = body.declare("bias", thisVariable.getField(biasField));
        Variable limit = body.declare("limit", thisVariable.getField(limitField));
        return new Bounds(bias, limit);
    }

    private static void generateConstructor(
            ClassDefinition classDefinition,
            Range range,
            Bindings bindings,
            FieldDefinition inputChannelsField,
            FieldDefinition emptyField,
            FieldDefinition biasField,
            FieldDefinition limitField,
            boolean intWidth)
    {
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        MethodDefinition constructor = classDefinition.constructor(inputChannelsParam)
                .access(PUBLIC);

        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();

        body.invokeSuperConstructor();
        body.append(thisVariable.setField(inputChannelsField, inputChannelsParam));

        // Bind the exact Constant nodes from the unaliased IR so ClassTemplateCache maps them to placeholders
        Variable low = body.declare("low", bindings.constant(range.low()));
        Variable high = body.declare("high", bindings.constant(range.high()));
        Variable empty = body.declare("empty", constantBoolean(false));

        if (!range.lowInclusive()) {
            body.append(IfStatement.builder()
                    .condition(low.equal(constantLong(Long.MAX_VALUE)))
                    .then(empty.set(constantBoolean(true)))
                    .otherwise(low.set(low.add(constantLong(1))))
                    .build());
        }
        if (!range.highInclusive()) {
            body.append(IfStatement.builder()
                    .condition(high.equal(constantLong(Long.MIN_VALUE)))
                    .then(empty.set(constantBoolean(true)))
                    .otherwise(high.set(high.subtract(constantLong(1))))
                    .build());
        }
        body.append(IfStatement.builder()
                .condition(low.greaterThan(high))
                .then(empty.set(constantBoolean(true)))
                .build());

        body.append(thisVariable.setField(emptyField, empty));
        if (intWidth) {
            Variable bias = body.declare("bias", constantInt(Integer.MIN_VALUE).subtract(low.cast(int.class)));
            body.append(thisVariable.setField(biasField, bias));
            body.append(thisVariable.setField(limitField, high.cast(int.class).add(bias)));
        }
        else {
            Variable bias = body.declare("bias", constantLong(Long.MIN_VALUE).subtract(low));
            body.append(thisVariable.setField(biasField, bias));
            body.append(thisVariable.setField(limitField, high.add(bias)));
        }
        body.ret();
    }
}
