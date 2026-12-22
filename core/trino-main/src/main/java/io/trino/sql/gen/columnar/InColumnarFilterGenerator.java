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
import com.google.common.collect.ImmutableSet;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.control.SwitchStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.airlift.bytecode.instruction.LabelNode;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.InputChannels;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.Binding;
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.InCodeGenerator;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.InputChannel;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowEvaluator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import io.trino.util.FastutilSetHelper;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.control.SwitchStatement.switchBuilder;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantTrue;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeStatic;
import static io.airlift.bytecode.expression.BytecodeExpressions.not;
import static io.airlift.bytecode.instruction.JumpInstruction.jump;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.INDETERMINATE;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.gen.BytecodeUtils.invoke;
import static io.trino.sql.gen.BytecodeUtils.loadConstant;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstanceWithoutTemplate;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.generateFilterMethods;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.inputChannel;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.supportsRawRead;
import static io.trino.util.CompilerUtils.makeClassName;
import static io.trino.util.FastutilSetHelper.toFastutilHashSet;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class InColumnarFilterGenerator
{
    // Lookup in Set is generally faster than switch case for not super tiny IN lists.
    // Tipping point is between 5 and 10 (using round 8)
    static final int MAX_SWITCH_CASE_VALUES = 8;

    private final Reference valueReference;
    private final boolean negated;
    private final Map<Symbol, Integer> layout;
    private final TypeOperators typeOperators;
    private final boolean useSwitchCase;
    private final Set<Object> constantValues;

    private final MethodHandle equalsMethodHandle;
    private final MethodHandle hashCodeMethodHandle;

    // A negated filter selects the rows where the value is NOT IN the list
    public InColumnarFilterGenerator(In in, boolean negated, Map<Symbol, Integer> layout, Metadata metadata, CharVarcharCoercion charVarcharCoercion, FunctionManager functionManager, TypeOperators typeOperators)
    {
        checkArgument(!in.valueList().isEmpty(), "At least one value is required in IN list");
        if (!(in.value() instanceof Reference)) {
            throw new UnsupportedOperationException("IN clause columnar evaluation is supported only on input references");
        }
        valueReference = (Reference) in.value();
        this.negated = negated;
        this.layout = requireNonNull(layout, "layout is null");
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
        List<Expression> expressions = in.valueList();
        for (Expression expression : expressions) {
            if (!(expression instanceof Constant constant)) {
                throw new UnsupportedOperationException("IN clause columnar evaluation is supported only on input reference against constants");
            }
            if (negated && constant.value() == null) {
                throw new UnsupportedOperationException("NOT IN columnar evaluation is not supported for a list with a null constant");
            }
        }
        List<Constant> testExpressions = expressions.stream()
                .map(Constant.class::cast)
                .collect(toImmutableList());

        Type valueType = valueReference.type();
        ResolvedFunction resolvedEqualsFunction = metadata.resolveOperator(charVarcharCoercion, EQUAL, ImmutableList.of(valueType, valueType));
        ResolvedFunction resolvedHashCodeFunction = metadata.resolveOperator(charVarcharCoercion, HASH_CODE, ImmutableList.of(valueType));
        ResolvedFunction resolvedIsIndeterminate = metadata.resolveOperator(charVarcharCoercion, INDETERMINATE, ImmutableList.of(valueType));
        equalsMethodHandle = functionManager.getScalarFunctionImplementation(resolvedEqualsFunction, simpleConvention(NULLABLE_RETURN, NEVER_NULL, NEVER_NULL)).getMethodHandle();
        hashCodeMethodHandle = functionManager.getScalarFunctionImplementation(resolvedHashCodeFunction, simpleConvention(FAIL_ON_NULL, NEVER_NULL)).getMethodHandle();
        MethodHandle indeterminateMethodHandle = functionManager.getScalarFunctionImplementation(resolvedIsIndeterminate, simpleConvention(FAIL_ON_NULL, NEVER_NULL)).getMethodHandle();

        ImmutableSet.Builder<Object> constantValuesBuilder = ImmutableSet.builder();
        for (Constant testValue : testExpressions) {
            if (isDeterminateConstant(testValue, indeterminateMethodHandle)) {
                constantValuesBuilder.add(testValue.value());
            }
        }
        constantValues = constantValuesBuilder.build();
        useSwitchCase = useSwitchCaseGeneration(valueType, expressions);
    }

    public Class<? extends ColumnarFilter> generateColumnarFilter(ClassTemplateCache<ColumnarFilter> templates, Expression filter)
    {
        // the bound lookup set and any switch labels derive from the constant values, so this
        // could never serve as a template; skip the template key's structural traversal and
        // expression copy, which for a large IN list is wasted work on every compilation
        return createClassInstanceWithoutTemplate(templates, filter, this::defineFilterClass);
    }

    private ClassDefinition defineFilterClass(CallSiteBinder callSiteBinder)
    {
        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName(ColumnarFilter.class.getSimpleName() + "_in", Optional.empty()),
                type(Object.class),
                type(ColumnarFilter.class));

        FieldDefinition inputChannelsField = generateGetInputChannels(classDefinition);
        generateConstructor(classDefinition, inputChannelsField);

        Type valueType = valueReference.type();
        Set<?> constantValuesSet = toFastutilHashSet(constantValues, valueType, hashCodeMethodHandle, equalsMethodHandle);
        Binding constant = callSiteBinder.bind(constantValuesSet, constantValuesSet.getClass());

        generateInFilterMethods(
                classDefinition,
                callSiteBinder,
                typeOperators,
                valueReference,
                layout,
                (scope, value, result) -> {
                    BytecodeBlock block = generateSetContainsCall(scope, constantValuesSet, constant, value, result);
                    if (negated) {
                        block.append(result.set(not(result)));
                    }
                    return block;
                });

        return classDefinition;
    }

    private static void generateConstructor(ClassDefinition classDefinition, FieldDefinition inputChannelsField)
    {
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        MethodDefinition constructorDefinition = classDefinition.declareConstructor(a(PUBLIC), inputChannelsParam);

        BytecodeBlock body = constructorDefinition.getBody();
        Variable thisVariable = constructorDefinition.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class);

        body.append(thisVariable.setField(inputChannelsField, inputChannelsParam));
        body.ret();
    }

    private BytecodeBlock generateSetContainsCall(Scope scope, Set<?> constantValuesSet, Binding constant, BytecodeExpression value, Variable result)
    {
        Class<?> javaType = valueReference.type().getJavaType();

        if (useSwitchCase) {
            LabelNode end = new LabelNode("end");
            LabelNode match = new LabelNode("match");
            LabelNode defaultLabel = new LabelNode("default");

            SwitchStatement.SwitchBuilder switchBuilder = switchBuilder();
            BytecodeBlock matchBlock = new BytecodeBlock()
                    .setDescription("match")
                    .visitLabel(match)
                    .append(result.set(constantTrue()))
                    .gotoLabel(end);
            BytecodeBlock defaultCaseBlock = new BytecodeBlock()
                    .setDescription("default")
                    .visitLabel(defaultLabel)
                    .append(result.set(constantFalse()))
                    .gotoLabel(end);
            for (Object constantValue : constantValues) {
                switchBuilder.addCase(toIntExact((Long) constantValue), jump(match));
            }
            switchBuilder.defaultCase(jump(defaultLabel));

            Variable expression = scope.createTempVariable(javaType);
            return new BytecodeBlock()
                    .comment("lookupSwitch(<stackValue>))")
                    .append(expression.set(value))
                    .append(new IfStatement()
                            .condition(invokeStatic(InCodeGenerator.class, "isInteger", boolean.class, expression))
                            .ifFalse(new BytecodeBlock()
                                    .gotoLabel(defaultLabel)))
                    .append(switchBuilder.expression(expression.cast(int.class)).build())
                    .append(matchBlock)
                    .append(defaultCaseBlock)
                    .visitLabel(end);
        }
        return new BytecodeBlock()
                .comment("inListSet.contains(<stackValue>)")
                .append(new BytecodeBlock()
                        .comment("value")
                        .append(value)
                        .comment("set")
                        .append(loadConstant(constant))
                        .invokeStatic(FastutilSetHelper.class, "in", boolean.class, javaType.isPrimitive() ? javaType : Object.class, constantValuesSet.getClass())
                        .putVariable(result));
    }

    private static boolean isDeterminateConstant(Expression expression, MethodHandle isIndeterminateFunction)
    {
        if (!(expression instanceof Constant constantExpression)) {
            return false;
        }
        Object value = constantExpression.value();
        // A NULL constant never matches IN
        if (value == null) {
            return false;
        }
        try {
            return !(boolean) isIndeterminateFunction.invoke(value);
        }
        catch (Throwable t) {
            throwIfUnchecked(t);
            throw new RuntimeException(t);
        }
    }

    static boolean useSwitchCaseGeneration(Type type, List<Expression> values)
    {
        // FastutilSetHelper#in does not work correctly for indeterminate values stored in structural types
        // https://github.com/trinodb/trino/issues/17213
        // Until we support HASH_SWITCH strategy for code generation here, we treat structural type as an unsupported case
        // and fall back to existing expression evaluator for small lists
        if (isStructural(type)) {
            throw new UnsupportedOperationException("Structural type not supported");
        }
        if (values.size() >= MAX_SWITCH_CASE_VALUES) {
            return false;
        }

        // A white-list is used to select types eligible for switch case generation.
        // For other types the long representation is not a faithful identity, e.g. REAL NaN
        // is equal to itself bit-wise, but the EQUAL operator returns false for it.
        if (!isDirectLongComparisonValidType(type)) {
            return false;
        }
        for (Expression expression : values) {
            if (!(expression instanceof Constant constantExpression)) {
                throw new UnsupportedOperationException("IN clause columnar evaluation is supported only on input reference against constants");
            }
            Object constant = constantExpression.value();
            // NULL constants are never switch cases
            if (constant == null) {
                continue;
            }
            long longConstant = ((Number) constant).longValue();
            if (longConstant < Integer.MIN_VALUE || longConstant > Integer.MAX_VALUE) {
                return false;
            }
        }
        return true;
    }

    // Emits the membership test of the current row's value for a single-column IN filter, setting result to the outcome.
    @FunctionalInterface
    interface ContainsCallGenerator
    {
        BytecodeBlock generate(Scope scope, BytecodeExpression value, Variable result);
    }

    // Generates filterPositionsRange and filterPositionsList for a single-column IN filter.
    static void generateInFilterMethods(ClassDefinition classDefinition, CallSiteBinder callSiteBinder, TypeOperators typeOperators, Reference valueReference, Map<Symbol, Integer> layout, ContainsCallGenerator containsCall)
    {
        // A null input satisfies neither IN nor NOT IN, so it is skipped before the value is read
        InputChannel channel = inputChannel(valueReference, layout, true, callSiteBinder);
        int field = channel.field();
        Type type = channel.type();
        RowEvaluator evaluator;
        if (supportsRawRead(type)) {
            evaluator = (scope, row, result) -> containsCall.generate(scope, row.rawValue(field), result);
        }
        else {
            MethodHandle readValue = typeOperators.getReadValueOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
            Binding readValueBinding = callSiteBinder.bind(readValue);
            evaluator = (scope, row, result) -> containsCall.generate(
                    scope,
                    invoke(readValueBinding, "readValue", row.valueBlock(field), row.valuePosition(field)),
                    result);
        }
        generateFilterMethods(classDefinition, ImmutableList.of(channel), (_, _) -> {}, evaluator);
    }
}
