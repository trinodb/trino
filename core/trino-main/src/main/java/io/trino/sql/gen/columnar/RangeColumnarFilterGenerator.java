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
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.IfStatement;
import io.trino.operator.project.InputChannels;
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.InputChannel;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowEvaluator;
import io.trino.sql.gen.columnar.SameColumnRange.Range;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;

import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.add;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantBoolean;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantLong;
import static io.airlift.bytecode.expression.BytecodeExpressions.equal;
import static io.airlift.bytecode.expression.BytecodeExpressions.greaterThan;
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThanOrEqual;
import static io.airlift.bytecode.expression.BytecodeExpressions.subtract;
import static io.trino.sql.gen.BytecodeUtils.loadConstant;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstance;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.generateFilterMethods;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.inputChannel;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.supportsRawRead;
import static io.trino.util.CompilerUtils.makeClassName;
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
    private final Range range;
    private final Map<Symbol, Integer> layout;

    RangeColumnarFilterGenerator(Range range, Map<Symbol, Integer> layout)
    {
        this.range = requireNonNull(range, "range is null");
        this.layout = requireNonNull(layout, "layout is null");
        checkState(supportsRawRead(range.reference().type()), "Range type is not read from raw arrays: %s", range.reference().type());
    }

    public Class<? extends ColumnarFilter> generateColumnarFilter(ClassTemplateCache<ColumnarFilter> templates, Expression filter)
    {
        return createClassInstance(templates, filter, this::defineFilterClass);
    }

    private ClassDefinition defineFilterClass(CallSiteBinder callSiteBinder)
    {
        String name = ColumnarFilter.class.getSimpleName() + "_range_" + range.reference().type().getBaseName();
        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName(name, Optional.empty()),
                type(Object.class),
                type(ColumnarFilter.class));

        FieldDefinition inputChannelsField = generateGetInputChannels(classDefinition);
        InputChannel channel = inputChannel(range.reference(), layout, true, callSiteBinder);
        boolean intWidth = channel.isIntWidthRaw();
        Class<?> boundType = intWidth ? int.class : long.class;

        // Precomputed in the constructor and stored in instance fields so C2 keeps bias and limit
        // in loop-invariant registers instead of rematerializing 64-bit constants inside the hot loop.
        FieldDefinition emptyField = classDefinition.declareField(a(PRIVATE, FINAL), "empty", boolean.class);
        FieldDefinition biasField = classDefinition.declareField(a(PRIVATE, FINAL), "bias", boundType);
        FieldDefinition limitField = classDefinition.declareField(a(PRIVATE, FINAL), "limit", boundType);

        RowEvaluator evaluator;
        if (intWidth) {
            evaluator = (scope, row, result) -> result.set(lessThanOrEqual(
                    add(row.rawIntValue(channel.field()), scope.getVariable("bias")),
                    scope.getVariable("limit")));
        }
        else {
            evaluator = (scope, row, result) -> result.set(lessThanOrEqual(
                    add(row.rawValue(channel.field()), scope.getVariable("bias")),
                    scope.getVariable("limit")));
        }

        generateFilterMethods(
                classDefinition,
                ImmutableList.of(channel),
                (scope, body) -> loadBounds(scope, body, emptyField, biasField, limitField),
                evaluator);

        generateConstructor(classDefinition, callSiteBinder, inputChannelsField, emptyField, biasField, limitField, intWidth);
        return classDefinition;
    }

    private static void loadBounds(Scope scope, BytecodeBlock body, FieldDefinition emptyField, FieldDefinition biasField, FieldDefinition limitField)
    {
        Variable thisVariable = scope.getThis();
        body.append(new IfStatement()
                .condition(thisVariable.getField(emptyField))
                .ifTrue(constantInt(0).ret()));
        scope.declareVariable("bias", body, thisVariable.getField(biasField));
        scope.declareVariable("limit", body, thisVariable.getField(limitField));
    }

    private void generateConstructor(
            ClassDefinition classDefinition,
            CallSiteBinder binder,
            FieldDefinition inputChannelsField,
            FieldDefinition emptyField,
            FieldDefinition biasField,
            FieldDefinition limitField,
            boolean intWidth)
    {
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        MethodDefinition constructorDefinition = classDefinition.declareConstructor(a(PUBLIC), inputChannelsParam);

        Scope scope = constructorDefinition.getScope();
        BytecodeBlock body = constructorDefinition.getBody();
        Variable thisVariable = constructorDefinition.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class);
        body.append(thisVariable.setField(inputChannelsField, inputChannelsParam));

        // Load the exact boxed literal instances from the IR so ClassTemplateCache can match them by identity
        Variable low = scope.declareVariable("low", body, loadConstant(binder, range.lowValue(), long.class));
        Variable high = scope.declareVariable("high", body, loadConstant(binder, range.highValue(), long.class));
        Variable empty = scope.declareVariable("empty", body, constantBoolean(false));

        if (!range.lowInclusive()) {
            body.append(new IfStatement()
                    .condition(equal(low, constantLong(Long.MAX_VALUE)))
                    .ifTrue(empty.set(constantBoolean(true)))
                    .ifFalse(low.set(add(low, constantLong(1)))));
        }
        if (!range.highInclusive()) {
            body.append(new IfStatement()
                    .condition(equal(high, constantLong(Long.MIN_VALUE)))
                    .ifTrue(empty.set(constantBoolean(true)))
                    .ifFalse(high.set(subtract(high, constantLong(1)))));
        }
        body.append(new IfStatement()
                .condition(greaterThan(low, high))
                .ifTrue(empty.set(constantBoolean(true))));

        body.append(thisVariable.setField(emptyField, empty));
        if (intWidth) {
            Variable bias = scope.declareVariable("bias", body, subtract(constantInt(Integer.MIN_VALUE), low.cast(int.class)));
            body.append(thisVariable.setField(biasField, bias));
            body.append(thisVariable.setField(limitField, add(high.cast(int.class), bias)));
        }
        else {
            Variable bias = scope.declareVariable("bias", body, subtract(constantLong(Long.MIN_VALUE), low));
            body.append(thisVariable.setField(biasField, bias));
            body.append(thisVariable.setField(limitField, add(high, bias)));
        }
        body.ret();
    }
}
