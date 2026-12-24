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
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.SwitchStatement;
import io.airlift.classfile.Variable;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.InputChannels;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.ClassTemplateCache.Bindings;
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
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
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
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstanceWithoutTemplate;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.generateFilterMethods;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.inputChannel;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.supportsRawRead;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.FastutilSetHelper.toFastutilHashSet;
import static java.lang.Math.toIntExact;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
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
    private final List<Object> constantValues;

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
        expressions.forEach(expression -> {
            if (!(expression instanceof Constant)) {
                throw new UnsupportedOperationException("IN clause columnar evaluation is supported only on input reference against constants");
            }
        });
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

        // Keep non-direct-long constants in a List rather than a Set: Java equals can collapse distinct
        // SQL values (for example, GEOMETRY values differing only in SRID or Z). FastutilSetHelper
        // deduplicates with SQL equality. Direct-long types compare identically by Java value, so
        // deduplicating them once up front serves both the switch and LongBitSetFilter.
        Collection<Object> constantValuesCollector = isDirectLongComparisonValidType(valueType) ? new LinkedHashSet<>() : new ArrayList<>();
        for (Constant testValue : testExpressions) {
            if (isDeterminateConstant(testValue, indeterminateMethodHandle)) {
                constantValuesCollector.add(testValue.value());
            }
            else if (negated) {
                throw new UnsupportedOperationException("NOT IN columnar evaluation is not supported for a list with an indeterminate constant");
            }
        }
        constantValues = ImmutableList.copyOf(constantValuesCollector);
        useSwitchCase = useSwitchCaseGeneration(valueType, expressions);
    }

    public Class<? extends ColumnarFilter> generateColumnarFilter(ClassTemplateCache<ColumnarFilter> templates, Expression filter)
    {
        // the bound lookup set and any switch labels derive from the constant values, so this
        // could never serve as a template; skip the template key's structural traversal and
        // expression copy, which for a large IN list is wasted work on every compilation
        return createClassInstanceWithoutTemplate(templates, filter, this::defineFilterClass);
    }

    private ClassDefinition defineFilterClass(Expression filter, Bindings bindings)
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc(ColumnarFilter.class.getSimpleName() + "_in"))
                .access(PUBLIC, FINAL)
                .addInterface(ColumnarFilter.class);

        FieldDefinition inputChannelsField = generateGetInputChannels(classDefinition);
        generateConstructor(classDefinition, inputChannelsField);

        ContainsCallGenerator containsCall;
        if (constantValues.isEmpty()) {
            containsCall = (_, _, result) -> block(result.set(constantBoolean(negated)));
        }
        else if (useSwitchCase) {
            containsCall = (_, value, result) -> generateSwitchContainsCall(value, result);
        }
        else {
            Set<?> constantValuesSet = toFastutilHashSet(constantValues, valueReference.type(), hashCodeMethodHandle, equalsMethodHandle);
            containsCall = (_, value, result) -> generateSetContainsCall(constantValuesSet, value, result);
        }

        generateInFilterMethods(
                classDefinition,
                typeOperators,
                valueReference,
                layout,
                containsCall);

        return classDefinition;
    }

    private static void generateConstructor(ClassDefinition classDefinition, FieldDefinition inputChannelsField)
    {
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        MethodDefinition constructor = classDefinition.constructor(inputChannelsParam)
                .access(PUBLIC);

        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(inputChannelsField, inputChannelsParam))
                .ret();
    }

    private CodeBlock generateSwitchContainsCall(BytecodeExpression value, Variable result)
    {
        CodeBlock.Builder block = blockBuilder().comment("lookupSwitch(<value>)");
        Variable valueVariable = block.declare("value", value);

        SwitchStatement.Builder switchBuilder = SwitchStatement.builder()
                .expression(valueVariable.cast(int.class));
        for (Object constantValue : constantValues) {
            switchBuilder.caseValue(toIntExact((Long) constantValue), result.set(constantBoolean(!negated)));
        }
        switchBuilder.defaultCase(result.set(constantBoolean(negated)));

        block.append(IfStatement.builder()
                .condition(isInteger(valueVariable))
                .then(switchBuilder.build())
                .otherwise(result.set(constantBoolean(negated)))
                .build());
        return block.build();
    }

    private static BytecodeExpression isInteger(Variable value)
    {
        return value.equal(value.cast(int.class).cast(long.class));
    }

    private CodeBlock generateSetContainsCall(Set<?> constantValuesSet, BytecodeExpression value, Variable result)
    {
        Class<?> javaType = valueReference.type().getJavaType();
        Class<?> argumentType = javaType.isPrimitive() ? javaType : Object.class;
        BytecodeExpression contains = invokeStatic(
                FastutilSetHelper.class,
                "in",
                methodType(boolean.class, argumentType, constantValuesSet.getClass()),
                value,
                boundConstant(constantValuesSet, constantValuesSet.getClass()));
        return blockBuilder()
                .comment("inListSet.contains(<value>)")
                .append(result.set(negated ? contains.not() : contains))
                .build();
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
        CodeBlock generate(Variable thisVariable, BytecodeExpression value, Variable result);
    }

    // Generates filterPositionsRange and filterPositionsList for a single-column IN filter.
    static void generateInFilterMethods(
            ClassDefinition classDefinition,
            TypeOperators typeOperators,
            Reference valueReference,
            Map<Symbol, Integer> layout,
            ContainsCallGenerator containsCall)
    {
        // A null input satisfies neither IN nor NOT IN, so it is skipped before the value is read
        InputChannel channel = inputChannel(valueReference, layout, true);
        int field = channel.field();
        Type type = channel.type();
        RowEvaluator<Void> evaluator;
        if (supportsRawRead(type)) {
            evaluator = (context, row, result) -> containsCall.generate(context.thisVariable(), row.rawValue(field), result);
        }
        else {
            MethodHandle readValue = typeOperators.getReadValueOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
            evaluator = (context, row, result) -> containsCall.generate(
                    context.thisVariable(),
                    boundMethodHandle(readValue).invoke(row.valueBlock(field), row.valuePosition(field)),
                    result);
        }
        generateFilterMethods(classDefinition, ImmutableList.of(channel), evaluator);
    }
}
