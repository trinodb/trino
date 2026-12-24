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
import com.google.common.collect.ImmutableList;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.SwitchStatement;
import io.airlift.classfile.Variable;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.type.CharVarcharCoercion;
import io.trino.util.FastutilSetHelper;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.INDETERMINATE;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.sql.gen.ExpressionCompilerUtils.castIfNeeded;
import static io.trino.sql.ir.IrExpressions.canNonNullValuesCompareNull;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.FastutilSetHelper.toFastutilHashSet;
import static java.lang.Math.toIntExact;

public final class InListGenerator
{
    private InListGenerator() {}

    enum SwitchGenerationCase
    {
        DIRECT_SWITCH,
        HASH_SWITCH,
        SET_CONTAINS,
    }

    static BytecodeExpression generateIn(
            In node,
            ExpressionGeneratorContext context,
            FunctionManager functionManager,
            Metadata metadata,
            TypeOperators typeOperators,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        if (templateBindings != null) {
            templateBindings.markValueDependent();
        }
        Variable wasNull = context.wasNull();
        Type valueSqlType = node.value().type();
        Class<?> valueType = accessibleType(valueSqlType.getJavaType());
        CodeBlock.Builder setup = context.block();

        if (node.valueList().isEmpty()) {
            // An empty IN list is an empty disjunction (false), while still evaluating the LHS for side effects/exceptions
            setup.append(context.generate(node.value()).pop());
            setup.append(wasNull.set(constantFalse()));
            return constantFalse();
        }

        ResolvedFunction equals = metadata.resolveOperator(charVarcharCoercion, EQUAL, ImmutableList.of(valueSqlType, valueSqlType));
        ResolvedFunction hashCode = metadata.resolveOperator(charVarcharCoercion, HASH_CODE, ImmutableList.of(valueSqlType));
        MethodHandle equalsHandle = functionManager.getScalarFunctionImplementation(equals, simpleConvention(NULLABLE_RETURN, NEVER_NULL, NEVER_NULL)).getMethodHandle();
        MethodHandle hashCodeHandle = functionManager.getScalarFunctionImplementation(hashCode, simpleConvention(FAIL_ON_NULL, NEVER_NULL)).getMethodHandle();
        boolean mayBeIndeterminate = !valueSqlType.getTypeOperatorDeclaration(typeOperators).getIndeterminateOperators().isEmpty();
        ResolvedFunction indeterminate = mayBeIndeterminate
                ? metadata.resolveOperator(charVarcharCoercion, INDETERMINATE, ImmutableList.of(valueSqlType))
                : null;
        MethodHandle indeterminateHandle = mayBeIndeterminate
                ? functionManager.getScalarFunctionImplementation(indeterminate, simpleConvention(FAIL_ON_NULL, NEVER_NULL)).getMethodHandle()
                : null;

        SwitchGenerationCase generationCase = checkSwitchGenerationCase(valueSqlType, node.valueList());
        // Keep non-direct-long constants in a List rather than a Set: Java equals can collapse distinct
        // SQL values (for example, GEOMETRY values differing only in SRID or Z). Duplicates are harmless;
        // the set path dedupes with SQL equality. Direct-long types compare identically by Java value,
        // so deduplicating them once up front serves both the switch and LongBitSetFilter.
        Collection<Object> constantValues = isDirectLongComparisonValidType(valueSqlType) ? new LinkedHashSet<>() : new ArrayList<>();
        List<Expression> tests = new ArrayList<>();
        for (Expression expression : node.valueList()) {
            if (isDeterminateConstant(expression, indeterminateHandle)) {
                constantValues.add(((Constant) expression).value());
            }
            else {
                tests.add(expression);
            }
        }

        Variable value = setup.declare(valueType, context.uniqueName("inValue"));
        setup.append(value.set(castIfNeeded(context.generate(node.value()), valueType)));
        Variable valueWasNull = setup.declare(context.uniqueName("inValueWasNull"), wasNull);
        setup.append(wasNull.set(constantFalse()));
        Variable result = setup.declare(context.uniqueName("inResult"), constantFalse());
        Variable seenNull = setup.declare(context.uniqueName("inSeenNull"), constantFalse());
        Variable complete = setup.declare(context.uniqueName("inComplete"), valueWasNull);

        if (!constantValues.isEmpty()) {
            CodeBlock lookupBlock = switch (generationCase) {
                case SET_CONTAINS -> generateSetContains(constantValues, valueSqlType, value, hashCodeHandle, equalsHandle, result, complete);
                case DIRECT_SWITCH -> generateDirectSwitch(constantValues, value, result, complete);
                case HASH_SWITCH -> generateHashSwitch(constantValues, valueSqlType, value, context, hashCode, hashCodeHandle, equals, result, seenNull, complete);
            };

            if (canNonNullValuesCompareNull(valueSqlType)) {
                // The lookup is based on hash codes, so it cannot find the items for which the comparison with an indeterminate value is NULL.
                // For example, ARRAY[1, null] IN (ARRAY[1, 2]) is NULL, but ARRAY[1, null] IN (ARRAY[2, 2]) is FALSE.
                // An indeterminate value is never equal to any item, so it is enough to check if any of the comparisons is NULL.
                MethodHandle boxedEquals = equalsHandle.asType(MethodType.methodType(Boolean.class, Object.class, Object.class));
                CodeBlock.Builder indeterminateCheck = blockBuilder();
                BytecodeExpression isIndeterminate = context.withBlock(indeterminateCheck).generateCall(indeterminate, ImmutableList.of(value));
                indeterminateCheck.append(IfStatement.builder()
                        .condition(isIndeterminate)
                        .then(block(seenNull.set(invokeStatic(
                                InListGenerator.class,
                                "isAnyComparisonNull",
                                methodType(boolean.class, Object.class, List.class, MethodHandle.class),
                                castIfNeeded(value, Object.class),
                                boundConstant(ImmutableList.copyOf(constantValues), List.class),
                                boundConstant(boxedEquals, MethodHandle.class)))))
                        .otherwise(lookupBlock)
                        .build());
                setup.append(IfStatement.builder()
                        .condition(complete.not())
                        .then(indeterminateCheck.build())
                        .build());
            }
            else {
                setup.append(IfStatement.builder()
                        .condition(complete.not())
                        .then(lookupBlock)
                        .build());
            }
        }

        generateTestChecks(setup, tests, valueType, value, context, equals, result, seenNull, complete);

        setup.append(wasNull.set(valueWasNull.or(seenNull.and(complete.not()))));
        return result;
    }

    private static CodeBlock generateSetContains(
            Collection<Object> constantValues,
            Type valueSqlType,
            Variable value,
            MethodHandle hashCodeHandle,
            MethodHandle equalsHandle,
            Variable result,
            Variable complete)
    {
        Set<?> constants = toFastutilHashSet(constantValues, valueSqlType, hashCodeHandle, equalsHandle);
        Class<?> callType = valueSqlType.getJavaType().isPrimitive() ? valueSqlType.getJavaType() : Object.class;
        BytecodeExpression callValue = castIfNeeded(value, callType);
        BytecodeExpression contains = invokeStatic(
                FastutilSetHelper.class,
                "in",
                methodType(boolean.class, callType, constants.getClass()),
                callValue,
                boundConstant(constants, constants.getClass()));
        return block(IfStatement.builder()
                .condition(contains)
                .then(block(result.set(constantTrue()), complete.set(constantTrue())))
                .build());
    }

    private static CodeBlock generateDirectSwitch(Collection<Object> constantValues, Variable value, Variable result, Variable complete)
    {
        SwitchStatement.Builder switchBuilder = SwitchStatement.builder().expression(value.cast(int.class));
        for (Object constant : constantValues) {
            switchBuilder.caseValue(toIntExact((Long) constant), block(result.set(constantTrue()), complete.set(constantTrue())));
        }
        switchBuilder.defaultCase(block());
        return block(IfStatement.builder()
                .condition(invokeStatic(InListGenerator.class, "isInteger", boolean.class, value))
                .then(switchBuilder.build())
                .build());
    }

    private static CodeBlock generateHashSwitch(
            Collection<Object> constantValues,
            Type valueSqlType,
            Variable value,
            ExpressionGeneratorContext context,
            ResolvedFunction hashCode,
            MethodHandle hashCodeHandle,
            ResolvedFunction equals,
            Variable result,
            Variable seenNull,
            Variable complete)
    {
        Map<Integer, List<Object>> hashBuckets = new LinkedHashMap<>();
        for (Object constant : constantValues) {
            try {
                int hash = Long.hashCode((long) hashCodeHandle.invoke(constant));
                hashBuckets.computeIfAbsent(hash, _ -> new ArrayList<>()).add(constant);
            }
            catch (Throwable throwable) {
                throw new IllegalArgumentException("Error processing IN statement: error calculating hash code for " + constant, throwable);
            }
        }
        CodeBlock.Builder lookup = blockBuilder();
        BytecodeExpression hash = invokeStatic(
                Long.class,
                "hashCode",
                int.class,
                context.withBlock(lookup).generateCall(hashCode, ImmutableList.of(value)));
        SwitchStatement.Builder switchBuilder = SwitchStatement.builder().expression(hash);
        hashBuckets.forEach((bucketHash, bucketConstants) -> {
            CodeBlock.Builder bucket = blockBuilder().description("IN hash bucket " + bucketHash);
            for (Object bucketConstant : bucketConstants) {
                BytecodeExpression testValue = ExpressionCompilerUtils.constant(bucketConstant, valueSqlType, context.wasNull());
                CodeBlock compare = compareAndRecordMatchOrNull(context, equals, value, testValue, result, seenNull, complete);
                bucket.append(IfStatement.builder()
                        .condition(complete.not())
                        .then(compare)
                        .build());
            }
            switchBuilder.caseValue(bucketHash, bucket.build());
        });
        switchBuilder.defaultCase(block());
        lookup.append(switchBuilder.build());
        return lookup.build();
    }

    private static void generateTestChecks(
            CodeBlock.Builder setup,
            List<Expression> tests,
            Class<?> valueType,
            Variable value,
            ExpressionGeneratorContext context,
            ResolvedFunction equals,
            Variable result,
            Variable seenNull,
            Variable complete)
    {
        Variable wasNull = context.wasNull();
        for (int index = 0; index < tests.size(); index++) {
            Expression testExpression = tests.get(index);
            CodeBlock.Builder test = blockBuilder().description("IN value " + index);
            ExpressionGeneratorContext testContext = context.withBlock(test);
            Optional<InputReferenceExpression> inputReference = testContext.tryInputReference(testExpression);
            if (inputReference.isPresent()) {
                // Pass column references directly so the equality call can use VALUE_BLOCK_POSITION_NOT_NULL
                // without materializing Slices or decoding/re-serializing GEOMETRY values per row.
                test.append(compareAndRecordMatchOrNull(testContext, equals, value, inputReference.get(), result, seenNull, complete));
            }
            else {
                Variable testValue = test.declare(valueType, context.uniqueName("inTestValue"));
                test.append(testValue.set(castIfNeeded(testContext.generate(testExpression), valueType)));
                Variable testWasNull = test.declare(context.uniqueName("inTestWasNull"), wasNull);
                test.append(wasNull.set(constantFalse()));

                CodeBlock compare = compareAndRecordMatchOrNull(testContext, equals, value, testValue, result, seenNull, complete);
                test.append(IfStatement.builder()
                        .condition(testWasNull)
                        .then(block(seenNull.set(constantTrue())))
                        .otherwise(compare)
                        .build());
            }
            setup.append(IfStatement.builder()
                    .condition(complete.not())
                    .then(test.build())
                    .build());
        }
    }

    private static CodeBlock compareAndRecordMatchOrNull(
            ExpressionGeneratorContext context,
            ResolvedFunction equals,
            Variable value,
            BytecodeExpression testValue,
            Variable result,
            Variable seenNull,
            Variable complete)
    {
        Variable wasNull = context.wasNull();
        CodeBlock.Builder compare = blockBuilder();
        BytecodeExpression equal = context.withBlock(compare).generateCall(equals, ImmutableList.of(value, testValue));
        Variable equalWasNull = compare.declare(context.uniqueName("inEqualWasNull"), wasNull);
        compare.append(wasNull.set(constantFalse()));
        compare.append(IfStatement.builder()
                .condition(equalWasNull)
                .then(block(seenNull.set(constantTrue())))
                .otherwise(IfStatement.builder()
                        .condition(equal)
                        .then(block(result.set(constantTrue()), complete.set(constantTrue())))
                        .build())
                .build());
        return compare.build();
    }

    private static boolean isDeterminateConstant(Expression expression, @Nullable MethodHandle indeterminate)
    {
        if (!(expression instanceof Constant constant) || constant.value() == null) {
            return false;
        }
        if (indeterminate == null) {
            return true;
        }
        try {
            return !(boolean) indeterminate.invoke(constant.value());
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    @VisibleForTesting
    static SwitchGenerationCase checkSwitchGenerationCase(Type type, List<Expression> values)
    {
        if (values.size() >= 8) {
            // SET_CONTAINS is generally faster for not super tiny IN lists.
            // Tipping point is between 5 and 10 (using round 8)
            return SwitchGenerationCase.SET_CONTAINS;
        }

        // A white-list is used to select types eligible for DIRECT_SWITCH.
        // For other types the long representation is not a faithful identity, e.g. REAL NaN
        // is equal to itself bit-wise, but the EQUAL operator returns false for it.
        if (!isDirectLongComparisonValidType(type)) {
            return SwitchGenerationCase.HASH_SWITCH;
        }
        for (Expression expression : values) {
            // Non-constant expressions and nulls are handled by the default case, so they do not
            // affect the choice between a direct and hashed switch.
            if (!(expression instanceof Constant constantExpression)) {
                continue;
            }
            Object constant = constantExpression.value();
            if (constant == null) {
                continue;
            }
            long longConstant = ((Number) constant).longValue();
            if (longConstant < Integer.MIN_VALUE || longConstant > Integer.MAX_VALUE) {
                return SwitchGenerationCase.HASH_SWITCH;
            }
        }
        return SwitchGenerationCase.DIRECT_SWITCH;
    }

    @UsedByGeneratedCode
    public static boolean isInteger(long value)
    {
        return value == (int) value;
    }

    @UsedByGeneratedCode
    public static boolean isAnyComparisonNull(Object value, List<?> constants, MethodHandle equals)
    {
        try {
            for (Object constant : constants) {
                if ((Boolean) equals.invokeExact(value, constant) == null) {
                    return true;
                }
            }
            return false;
        }
        catch (Throwable t) {
            throwIfUnchecked(t);
            throw new RuntimeException(t);
        }
    }
}
