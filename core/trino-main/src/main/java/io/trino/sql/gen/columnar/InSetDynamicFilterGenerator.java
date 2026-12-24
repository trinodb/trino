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
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.InputChannels;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstanceDirect;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.InColumnarFilterGenerator.MAX_SWITCH_CASE_VALUES;
import static io.trino.sql.gen.columnar.InColumnarFilterGenerator.generateInFilterMethods;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.FastutilSetHelper.toFastutilHashSet;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

// Generates an IN filter that reads its value set from an instance field, so one class per
// (value type, set class) is reused across dynamic filters with a stable JVM class identity.
public final class InSetDynamicFilterGenerator
{
    private final Reference valueReference;
    private final Map<Symbol, Integer> layout;
    private final TypeOperators typeOperators;
    private final Type valueType;
    private final Class<?> setClass;
    private final Set<?> valueSet;

    // Returns empty when the IN predicate is not an eligible dynamic filter, so the caller
    // falls back to the shared cache path.
    public static Optional<InSetDynamicFilterGenerator> tryCreate(In in, Map<Symbol, Integer> layout, Metadata metadata, CharVarcharCoercion charVarcharCoercion, FunctionManager functionManager, TypeOperators typeOperators)
    {
        if (!(in.value() instanceof Reference valueReference)) {
            return Optional.empty();
        }
        // Keep non-direct-long constants in a List rather than a Set: Java equals can collapse distinct
        // SQL values (for example, GEOMETRY values differing only in SRID or Z). FastutilSetHelper
        // deduplicates with SQL equality. Direct-long types compare identically by Java value.
        Collection<Object> values = isDirectLongComparisonValidType(valueReference.type())
                ? new LinkedHashSet<>()
                : new ArrayList<>(in.valueList().size());
        for (Expression expression : in.valueList()) {
            if (!(expression instanceof Constant constant) || constant.value() == null) {
                return Optional.empty();
            }
            values.add(constant.value());
        }
        return tryCreate(valueReference, ImmutableList.copyOf(values), layout, metadata, charVarcharCoercion, functionManager, typeOperators);
    }

    // The values must be non-null; direct-long values must be distinct. Returns empty when they
    // are not an eligible dynamic filter, so the caller falls back to the shared cache path.
    public static Optional<InSetDynamicFilterGenerator> tryCreate(Reference valueReference, List<Object> distinctNonNullValues, Map<Symbol, Integer> layout, Metadata metadata, CharVarcharCoercion charVarcharCoercion, FunctionManager functionManager, TypeOperators typeOperators)
    {
        Type valueType = valueReference.type();
        // FastutilSetHelper does not handle indeterminate values in structural types
        if (isStructural(valueType)) {
            return Optional.empty();
        }
        if (distinctNonNullValues.isEmpty()) {
            return Optional.empty();
        }

        // Small integer IN lists compile to a lookupswitch with tiny baked data; leave them on the
        // shared cache path where the switch is faster and retention is not a concern.
        if (distinctNonNullValues.size() < MAX_SWITCH_CASE_VALUES) {
            List<Expression> constants = distinctNonNullValues.stream()
                    .map(value -> (Expression) new Constant(valueType, value))
                    .collect(toImmutableList());
            if (InColumnarFilterGenerator.useSwitchCaseGeneration(valueType, constants)) {
                return Optional.empty();
            }
        }
        ResolvedFunction resolvedEquals = metadata.resolveOperator(charVarcharCoercion, EQUAL, ImmutableList.of(valueType, valueType));
        ResolvedFunction resolvedHashCode = metadata.resolveOperator(charVarcharCoercion, HASH_CODE, ImmutableList.of(valueType));
        MethodHandle equalsHandle = functionManager.getScalarFunctionImplementation(resolvedEquals, simpleConvention(NULLABLE_RETURN, NEVER_NULL, NEVER_NULL)).getMethodHandle();
        MethodHandle hashCodeHandle = functionManager.getScalarFunctionImplementation(resolvedHashCode, simpleConvention(FAIL_ON_NULL, NEVER_NULL)).getMethodHandle();
        Set<?> valueSet = toFastutilHashSet(distinctNonNullValues, valueType, hashCodeHandle, equalsHandle);
        return Optional.of(new InSetDynamicFilterGenerator(valueReference, layout, valueSet, typeOperators));
    }

    private InSetDynamicFilterGenerator(Reference valueReference, Map<Symbol, Integer> layout, Set<?> valueSet, TypeOperators typeOperators)
    {
        this.valueReference = requireNonNull(valueReference, "valueReference is null");
        this.layout = requireNonNull(layout, "layout is null");
        this.valueSet = requireNonNull(valueSet, "valueSet is null");
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
        this.valueType = valueReference.type();
        this.setClass = valueSet.getClass();
    }

    public Type valueType()
    {
        return valueType;
    }

    public Class<?> setClass()
    {
        return setClass;
    }

    public Set<?> valueSet()
    {
        return valueSet;
    }

    public Class<? extends ColumnarFilter> generateColumnarFilter()
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc(ColumnarFilter.class.getSimpleName() + "_in_dynamic"))
                .access(PUBLIC, FINAL)
                .addInterface(ColumnarFilter.class);

        FieldDefinition inputChannelsField = generateGetInputChannels(classDefinition);
        FieldDefinition valueSetField = classDefinition.field("valueSet", setClass)
                .access(PRIVATE, FINAL)
                .build();
        generateConstructor(classDefinition, inputChannelsField, valueSetField, setClass);

        generateInFilterMethods(
                classDefinition,
                typeOperators,
                valueReference,
                layout,
                (thisVariable, value, result) -> generateSetContainsCall(valueSetField, thisVariable, value, result));

        // like every other columnar filter class, describe itself in debuggers and logs; the
        // bound value set is not included, since it can be arbitrarily large and this class is
        // shared across dynamic filters that each bind their own set as a constructor argument
        String description = ColumnarFilter.class.getSimpleName() + "{IN dynamic filter, valueType=" + valueType + "}";
        classDefinition.method("toString", String.class)
                .access(PUBLIC)
                .body()
                .ret(constantString(description));

        return createClassInstanceDirect(classDefinition);
    }

    private static void generateConstructor(ClassDefinition classDefinition, FieldDefinition inputChannelsField, FieldDefinition valueSetField, Class<?> setClass)
    {
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        Parameter valueSetParam = arg("valueSet", setClass);
        MethodDefinition constructor = classDefinition.constructor(inputChannelsParam, valueSetParam)
                .access(PUBLIC);

        Variable thisVariable = constructor.thisVariable();
        constructor.body()
                .invokeSuperConstructor()
                .append(thisVariable.setField(inputChannelsField, inputChannelsParam))
                .append(thisVariable.setField(valueSetField, valueSetParam))
                .ret();
    }

    private CodeBlock generateSetContainsCall(FieldDefinition valueSetField, Variable thisVariable, BytecodeExpression value, Variable result)
    {
        Class<?> javaType = valueType.getJavaType();
        Class<?> argumentType = javaType.isPrimitive() ? javaType : Object.class;
        return blockBuilder()
                .comment("valueSet.contains(value)")
                .append(result.set(thisVariable.getField(valueSetField)
                        .invokeVirtual(classDesc(setClass), "contains", methodType(boolean.class, argumentType), value)))
                .build();
    }
}
