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
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.airlift.slice.Slice;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.InputChannels;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.CachedInstanceBinder;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.ClassTemplateCache.Bindings;
import io.trino.sql.gen.RegulatorExpressionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.InputChannel;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowAccess;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowContext;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowEvaluator;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.metadata.FunctionManager.FunctionSource.CONNECTOR;
import static io.trino.metadata.FunctionManager.sourceOf;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.metadata.OperatorNameUtil.isOperatorName;
import static io.trino.metadata.OperatorNameUtil.unmangleOperator;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NULL_FLAG;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.DEFAULT_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstance;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.fieldOf;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.generateFilterMethods;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.inputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.supportsRawRead;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public class CallColumnarFilterGenerator
{
    private final ResolvedFunction function;
    private final boolean negated;
    private final Map<Symbol, Integer> layout;
    private final FunctionManager functionManager;

    // A negated filter selects the rows where the call returns false, and never a row where it returns null
    public CallColumnarFilterGenerator(Call call, boolean negated, Map<Symbol, Integer> layout, FunctionManager functionManager)
    {
        requireNonNull(call, "call is null");
        call.arguments().forEach(expression -> {
            if (!(expression instanceof Reference) && !(expression instanceof Constant)) {
                throw new UnsupportedOperationException("Call expression with unsupported argument: " + expression);
            }
            if (expression instanceof Constant constant) {
                if (constant.value() == null) {
                    throw new UnsupportedOperationException("Call expressions with null constant are not supported");
                }
            }
        });
        call.function().signature().getArgumentTypes().forEach(argumentType -> {
            if (argumentType instanceof FunctionType) {
                throw new UnsupportedOperationException("Functions with lambda arguments are not supported");
            }
        });
        this.function = call.function();
        this.negated = negated;
        this.layout = requireNonNull(layout, "layout is null");
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
    }

    public Class<? extends ColumnarFilter> generateColumnarFilter(ClassTemplateCache<ColumnarFilter> templates, Expression filter)
    {
        return createClassInstance(templates, filter, this::defineFilterClass);
    }

    private ClassDefinition defineFilterClass(Expression filter, Bindings bindings)
    {
        Call targetCall = negated ? (Call) ((Call) filter).arguments().getFirst() : (Call) filter;
        List<Expression> filterArguments = targetCall.arguments();
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc(ColumnarFilter.class.getSimpleName() + function.signature().getName()))
                .access(PUBLIC, FINAL)
                .addInterface(ColumnarFilter.class);

        FieldDefinition inputChannelsField = generateGetInputChannels(classDefinition);

        List<Boolean> argumentNullable = function.functionNullability().getArgumentNullable();
        List<InputChannel> channels = inputChannels(filterArguments, layout, argumentNullable);
        BiFunction<Variable, CodeBlock.Builder, Map<Integer, Variable>> setup = (_, body) -> declareConstantVariables(filterArguments, bindings, body);
        Optional<MethodHandle> instanceFactory;
        Optional<FieldDefinition> cachedInstanceField;
        RowEvaluator<Map<Integer, Variable>> evaluator;
        Optional<BinaryOperator<BytecodeExpression>> directLongComparison = directLongComparison(filterArguments, argumentNullable);
        Optional<MethodHandle> pattern = channels.isEmpty() ? Optional.empty() : RegulatorExpressionCompiler.bindPattern(bindings, function, filterArguments);
        if (pattern.isPresent()) {
            // The handle already holds the pattern. Only the input string is read from the page.
            setup = (_, _) -> ImmutableMap.of();
            int field = channels.getFirst().field();
            MethodHandle handle = pattern.orElseThrow();
            instanceFactory = Optional.empty();
            cachedInstanceField = Optional.empty();
            evaluator = (_, row, result) -> {
                BytecodeExpression matches = boundMethodHandle(handle).invoke(
                        row.valueBlock(field).invoke("getSlice", Slice.class, row.valuePosition(field)));
                return block(result.set(negated ? matches.not() : matches));
            };
        }
        else if (directLongComparison.isPresent()) {
            BinaryOperator<BytecodeExpression> comparison = directLongComparison.get();
            instanceFactory = Optional.empty();
            cachedInstanceField = Optional.empty();
            evaluator = (context, row, result) -> {
                BytecodeExpression matches = comparison.apply(
                        argumentValue(0, filterArguments, context.setup(), row),
                        argumentValue(1, filterArguments, context.setup(), row));
                return block(result.set(negated ? matches.not() : matches));
            };
        }
        else {
            FunctionCall call = resolveFunctionCall(filterArguments, argumentNullable);
            MethodHandle methodHandle = call.implementation().getMethodHandle();
            instanceFactory = call.implementation().getInstanceFactory();
            cachedInstanceField = instanceFactory.map(factory -> classDefinition.field("__cachedInstance", accessibleType(factory.type().returnType()))
                    .access(PRIVATE, FINAL)
                    .build());
            CachedInstanceBinder cachedInstanceBinder = new CachedInstanceBinder(classDefinition);
            evaluator = (context, row, result) -> generateFunctionCall(
                    filterArguments,
                    methodHandle,
                    call.convention(),
                    cachedInstanceField,
                    cachedInstanceBinder,
                    context,
                    row,
                    result);
        }

        generateFilterMethods(classDefinition, channels, setup, evaluator);

        generateConstructor(classDefinition, inputChannelsField, cachedInstanceField, instanceFactory);
        return classDefinition;
    }

    private InvocationConvention invocationConvention(List<Expression> filterArguments, List<Boolean> argumentNullable, boolean rawValues)
    {
        ImmutableList.Builder<InvocationArgumentConvention> conventions = ImmutableList.builderWithExpectedSize(filterArguments.size());
        for (int i = 0; i < filterArguments.size(); i++) {
            Expression argument = filterArguments.get(i);
            boolean rawArgument = rawValues && argument instanceof Reference reference && supportsRawRead(reference.type());
            if (argument instanceof Constant || (rawArgument && !argumentNullable.get(i))) {
                conventions.add(NEVER_NULL);
            }
            else if (rawArgument) {
                conventions.add(NULL_FLAG);
            }
            else if (argumentNullable.get(i)) {
                conventions.add(VALUE_BLOCK_POSITION);
            }
            else {
                conventions.add(VALUE_BLOCK_POSITION_NOT_NULL);
            }
        }
        InvocationReturnConvention returnConvention;
        if (!function.functionNullability().isReturnNullable()) {
            returnConvention = FAIL_ON_NULL;
        }
        else if (negated) {
            // The default for null is false, which a negated filter would select
            returnConvention = NULLABLE_RETURN;
        }
        else {
            returnConvention = DEFAULT_ON_NULL;
        }
        return new InvocationConvention(conventions.build(), returnConvention, true, true);
    }

    private FunctionCall resolveFunctionCall(List<Expression> filterArguments, List<Boolean> argumentNullable)
    {
        InvocationConvention rawConvention = invocationConvention(filterArguments, argumentNullable, true);
        try {
            return new FunctionCall(rawConvention, functionManager.getScalarFunctionImplementation(function, rawConvention));
        }
        catch (RuntimeException _) {
            // The raw form fails when the function accepts only a value block and position, or when it exceeds the 255 parameter slot limit.
            // A real resolution failure repeats in the lookup below.
        }
        InvocationConvention valueBlockConvention = invocationConvention(filterArguments, argumentNullable, false);
        return new FunctionCall(valueBlockConvention, functionManager.getScalarFunctionImplementation(function, valueBlockConvention));
    }

    private record FunctionCall(InvocationConvention convention, ScalarFunctionImplementation implementation)
    {
        private FunctionCall
        {
            requireNonNull(convention, "convention is null");
            requireNonNull(implementation, "implementation is null");
        }
    }

    private static Map<Integer, Variable> declareConstantVariables(List<Expression> filterArguments, Bindings bindings, CodeBlock.Builder body)
    {
        Map<Integer, Variable> constants = new HashMap<>();
        for (int i = 0; i < filterArguments.size(); i++) {
            // Booleans are part of the template key. Other constants are placeholder bindings, so filters differing only in them reuse the same compiled unit.
            if (filterArguments.get(i) instanceof Constant constant && constant.type().getJavaType() != boolean.class) {
                constants.put(i, body.declare("constant_" + i, bindings.constant(constant)));
            }
        }
        return constants;
    }

    private CodeBlock generateFunctionCall(
            List<Expression> filterArguments,
            MethodHandle methodHandle,
            InvocationConvention convention,
            Optional<FieldDefinition> cachedInstanceField,
            CachedInstanceBinder cachedInstanceBinder,
            RowContext<Map<Integer, Variable>> context,
            RowAccess row,
            Variable result)
    {
        String functionName = function.signature().getName().functionName();
        CodeBlock.Builder block = blockBuilder().description("invoke " + functionName);
        List<BytecodeExpression> invocationArguments = new ArrayList<>();

        MethodType methodType = methodHandle.type();
        boolean instanceIsBound = false;
        for (Class<?> parameterType : methodType.parameterArray()) {
            if (cachedInstanceField.isPresent() && !instanceIsBound) {
                FieldDefinition instanceField = cachedInstanceField.get();
                checkState(classDesc(accessibleType(parameterType)).equals(instanceField.type()), "Mismatched type for instance parameter");
                invocationArguments.add(context.thisVariable().getField(instanceField));
                instanceIsBound = true;
            }
            else if (parameterType == ConnectorSession.class) {
                invocationArguments.add(functionSession(cachedInstanceBinder, context, block));
            }
        }
        for (int i = 0; i < filterArguments.size(); i++) {
            switch (convention.getArgumentConvention(i)) {
                case NEVER_NULL -> invocationArguments.add(argumentValue(i, filterArguments, context.setup(), row));
                case NULL_FLAG -> {
                    int field = fieldOf((Reference) filterArguments.get(i), layout);
                    // The value is read only for a non-null position
                    Variable isNull = block.declare("isNull_" + i, row.rawValueIsNull(field));
                    BytecodeExpression value = row.rawValue(field);
                    invocationArguments.add(inlineIf(isNull, defaultValue(value.type()), value));
                    invocationArguments.add(isNull);
                }
                case VALUE_BLOCK_POSITION, VALUE_BLOCK_POSITION_NOT_NULL -> {
                    int field = fieldOf((Reference) filterArguments.get(i), layout);
                    invocationArguments.add(row.valueBlock(field));
                    invocationArguments.add(row.valuePosition(field));
                }
                default -> throw new IllegalStateException("Unexpected argument convention: " + convention.getArgumentConvention(i));
            }
        }
        BytecodeExpression callResult = boundMethodHandle(methodHandle).invoke(invocationArguments.toArray(BytecodeExpression[]::new));
        if (convention.getReturnConvention() == NULLABLE_RETURN) {
            Variable returnValue = block.declare("returnValue", callResult);
            block.append(result.set(returnValue.isNotNull().and(returnValue.invoke("booleanValue", boolean.class).not())));
            return block.build();
        }
        block.append(result.set(negated ? callResult.not() : callResult));
        return block.build();
    }

    // A connector function reads the session bound to its catalog, which is cached in a field of the filter
    private BytecodeExpression functionSession(CachedInstanceBinder cachedInstanceBinder, RowContext<?> context, CodeBlock.Builder block)
    {
        if (sourceOf(function) == CONNECTOR) {
            return cachedInstanceBinder.loadConnectorSession(context.thisVariable(), context.session(), function.catalogHandle(), block, "connectorSession");
        }
        return context.session();
    }

    private BytecodeExpression argumentValue(int index, List<Expression> filterArguments, Map<Integer, Variable> constants, RowAccess row)
    {
        Expression argument = filterArguments.get(index);
        if (argument instanceof Reference reference) {
            return row.rawValue(fieldOf(reference, layout));
        }
        Constant constant = (Constant) argument;
        if (constant.type().getJavaType() == boolean.class) {
            return constantBoolean((Boolean) constant.value());
        }
        return requireNonNull(constants.get(index), "constant variable not declared for index " + index);
    }

    private Optional<BinaryOperator<BytecodeExpression>> directLongComparison(List<Expression> filterArguments, List<Boolean> argumentNullable)
    {
        if (filterArguments.size() != 2 || argumentNullable.contains(true)) {
            return Optional.empty();
        }
        Type leftType = filterArguments.getFirst().type();
        if (!leftType.equals(filterArguments.get(1).type()) || !isDirectLongComparisonValidType(leftType)) {
            return Optional.empty();
        }
        checkState(supportsRawRead(leftType), "Direct comparison type is not read from raw arrays: %s", leftType);
        CatalogSchemaFunctionName name = function.name();
        if (!isBuiltinFunctionName(name) || !isOperatorName(name.functionName())) {
            return Optional.empty();
        }
        return switch (unmangleOperator(name.functionName())) {
            case EQUAL -> Optional.of(BytecodeExpression::equal);
            case LESS_THAN -> Optional.of(BytecodeExpression::lessThan);
            case LESS_THAN_OR_EQUAL -> Optional.of(BytecodeExpression::lessThanOrEqual);
            default -> Optional.empty();
        };
    }

    private static void generateConstructor(
            ClassDefinition classDefinition,
            FieldDefinition inputChannelsField,
            Optional<FieldDefinition> cachedInstanceField,
            Optional<MethodHandle> instanceFactory)
    {
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        MethodDefinition constructor = classDefinition.constructor(inputChannelsParam)
                .access(PUBLIC);

        CodeBlock.Builder body = constructor.body();
        Variable thisVariable = constructor.thisVariable();
        body.invokeSuperConstructor();
        body.append(thisVariable.setField(inputChannelsField, inputChannelsParam));
        cachedInstanceField.ifPresent(field -> body.append(thisVariable.setField(field, boundMethodHandle(instanceFactory.orElseThrow()).invoke())));
        body.ret();
    }
}
