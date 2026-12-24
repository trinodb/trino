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
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.airlift.bytecode.expression.BytecodeExpressions;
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
import io.trino.sql.gen.Binding;
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.RegulatorExpressionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.InputChannel;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowAccess;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RowEvaluator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.BinaryOperator;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.and;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantBoolean;
import static io.airlift.bytecode.expression.BytecodeExpressions.defaultValue;
import static io.airlift.bytecode.expression.BytecodeExpressions.inlineIf;
import static io.airlift.bytecode.expression.BytecodeExpressions.isNotNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.not;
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
import static io.trino.sql.gen.BytecodeUtils.invoke;
import static io.trino.sql.gen.BytecodeUtils.loadBindingHandle;
import static io.trino.sql.gen.BytecodeUtils.loadConstant;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstance;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.fieldOf;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.generateFilterMethods;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.inputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.supportsRawRead;
import static io.trino.util.CompilerUtils.makeClassName;
import static java.util.Objects.requireNonNull;

public class CallColumnarFilterGenerator
{
    private final ResolvedFunction function;
    private final List<Expression> arguments;
    private final boolean negated;
    private final Map<Symbol, Integer> layout;
    private final FunctionManager functionManager;

    // A negated filter selects the rows where the call returns false, and never a row where it returns null
    public CallColumnarFilterGenerator(ResolvedFunction function, List<Expression> arguments, boolean negated, Map<Symbol, Integer> layout, FunctionManager functionManager)
    {
        arguments.forEach(expression -> {
            if (!(expression instanceof Reference) && !(expression instanceof Constant)) {
                throw new UnsupportedOperationException("Call expression with unsupported argument: " + expression);
            }
            if (expression instanceof Constant constant) {
                if (constant.value() == null) {
                    throw new UnsupportedOperationException("Call expressions with null constant are not supported");
                }
            }
        });
        function.signature().getArgumentTypes().forEach(argumentType -> {
            if (argumentType instanceof FunctionType) {
                throw new UnsupportedOperationException("Functions with lambda arguments are not supported");
            }
        });
        this.function = requireNonNull(function, "function is null");
        this.arguments = ImmutableList.copyOf(requireNonNull(arguments, "arguments is null"));
        this.negated = negated;
        this.layout = requireNonNull(layout, "layout is null");
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
    }

    public Class<? extends ColumnarFilter> generateColumnarFilter(ClassTemplateCache<ColumnarFilter> templates, Expression filter)
    {
        return createClassInstance(templates, filter, this::defineFilterClass);
    }

    private ClassDefinition defineFilterClass(CallSiteBinder callSiteBinder)
    {
        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName(ColumnarFilter.class.getSimpleName() + function.signature().getName(), Optional.empty()),
                type(Object.class),
                type(ColumnarFilter.class));

        CachedInstanceBinder cachedInstanceBinder = new CachedInstanceBinder(classDefinition, callSiteBinder);

        FieldDefinition inputChannelsField = generateGetInputChannels(classDefinition);

        List<Boolean> argumentNullable = function.functionNullability().getArgumentNullable();
        List<InputChannel> channels = inputChannels(arguments, layout, argumentNullable, callSiteBinder);
        BiConsumer<Scope, BytecodeBlock> setup = (scope, body) -> declareConstantVariables(callSiteBinder, scope, body);
        RowEvaluator evaluator;
        Optional<BinaryOperator<BytecodeExpression>> directLongComparison = directLongComparison(argumentNullable);
        Optional<Binding> pattern = channels.isEmpty() ? Optional.empty() : RegulatorExpressionCompiler.bindPattern(callSiteBinder, function, arguments);
        if (pattern.isPresent()) {
            // The handle already holds the pattern. Only the input string is read from the page.
            setup = (_, _) -> {};
            int field = channels.getFirst().field();
            Binding binding = pattern.orElseThrow();
            evaluator = (_, row, result) -> {
                BytecodeExpression matches = invoke(
                        binding,
                        function.name().functionName(),
                        row.valueBlock(field).invoke("getSlice", Slice.class, row.valuePosition(field)));
                return result.set(negated ? not(matches) : matches);
            };
        }
        else if (directLongComparison.isPresent()) {
            BinaryOperator<BytecodeExpression> comparison = directLongComparison.get();
            evaluator = (scope, row, result) -> {
                BytecodeExpression matches = comparison.apply(argumentValue(0, scope, row), argumentValue(1, scope, row));
                return result.set(negated ? not(matches) : matches);
            };
        }
        else {
            evaluator = functionCallEvaluator(argumentNullable, cachedInstanceBinder, callSiteBinder);
        }

        generateFilterMethods(classDefinition, channels, setup, evaluator);

        generateConstructor(classDefinition, cachedInstanceBinder, inputChannelsField);
        return classDefinition;
    }

    private RowEvaluator functionCallEvaluator(List<Boolean> argumentNullable, CachedInstanceBinder cachedInstanceBinder, CallSiteBinder binder)
    {
        FunctionCall call = resolveFunctionCall(argumentNullable);
        Binding binding = binder.bind(call.implementation().getMethodHandle());
        return (scope, row, result) -> generateFunctionCall(
                call.implementation(),
                call.convention(),
                binding,
                instanceFactory -> scope.getThis().getField(cachedInstanceBinder.getCachedInstance(instanceFactory)),
                binder,
                scope,
                row,
                result);
    }

    private InvocationConvention invocationConvention(List<Boolean> argumentNullable, boolean rawValues)
    {
        ImmutableList.Builder<InvocationArgumentConvention> conventions = ImmutableList.builderWithExpectedSize(arguments.size());
        for (int i = 0; i < arguments.size(); i++) {
            Expression argument = arguments.get(i);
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

    private FunctionCall resolveFunctionCall(List<Boolean> argumentNullable)
    {
        InvocationConvention rawConvention = invocationConvention(argumentNullable, true);
        try {
            return new FunctionCall(rawConvention, functionManager.getScalarFunctionImplementation(function, rawConvention));
        }
        catch (RuntimeException _) {
            // The raw form fails when the function accepts only a value block and position, or when it exceeds the 255 parameter slot limit.
            // A real resolution failure repeats in the lookup below.
        }
        InvocationConvention valueBlockConvention = invocationConvention(argumentNullable, false);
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

    private void declareConstantVariables(CallSiteBinder binder, Scope scope, BytecodeBlock body)
    {
        for (int i = 0; i < arguments.size(); i++) {
            // Booleans are part of the template key. Other constants are class data, so filters differing only in them reuse the same bytecode template.
            if (arguments.get(i) instanceof Constant constant && constant.type().getJavaType() != boolean.class) {
                scope.declareVariable("constant_" + i, body, loadConstant(binder, constant.value(), constant.type().getJavaType()));
            }
        }
    }

    private BytecodeNode generateFunctionCall(
            ScalarFunctionImplementation implementation,
            InvocationConvention convention,
            Binding binding,
            Function<MethodHandle, BytecodeNode> instanceFactory,
            CallSiteBinder binder,
            Scope scope,
            RowAccess row,
            Variable result)
    {
        String functionName = function.signature().getName().functionName();
        BytecodeBlock block = new BytecodeBlock().setDescription("invoke " + functionName);
        Optional<BytecodeNode> instance = implementation.getInstanceFactory().map(instanceFactory);
        MethodType methodType = binding.getType();
        boolean classDataBinding = binding.getKind() == Binding.Kind.HANDLE;
        if (classDataBinding) {
            block.append(loadBindingHandle(binding));
        }

        boolean instanceIsBound = false;
        for (Class<?> parameterType : methodType.parameterArray()) {
            if (instance.isPresent() && !instanceIsBound) {
                checkState(parameterType.equals(binder.getAccessibleType(implementation.getInstanceFactory().get().type().returnType())), "Mismatched type for instance parameter");
                block.append(instance.get());
                instanceIsBound = true;
            }
            else if (parameterType == ConnectorSession.class) {
                block.append(scope.getVariable("session"));
            }
        }
        for (int i = 0; i < arguments.size(); i++) {
            switch (convention.getArgumentConvention(i)) {
                case NEVER_NULL -> block.append(argumentValue(i, scope, row));
                case NULL_FLAG -> {
                    int field = fieldOf((Reference) arguments.get(i), layout);
                    // The value is read only for a non-null position
                    Variable isNull = scope.getOrCreateTempVariable(boolean.class);
                    BytecodeExpression value = row.rawValue(field);
                    block.append(isNull.set(row.rawValueIsNull(field)));
                    block.append(inlineIf(isNull, defaultValue(value.getType()), value));
                    block.append(isNull);
                    scope.releaseTempVariableForReuse(isNull);
                }
                case VALUE_BLOCK_POSITION, VALUE_BLOCK_POSITION_NOT_NULL -> {
                    int field = fieldOf((Reference) arguments.get(i), layout);
                    block.append(row.valueBlock(field));
                    block.append(row.valuePosition(field));
                }
                default -> throw new IllegalStateException("Unexpected argument convention: " + convention.getArgumentConvention(i));
            }
        }
        if (classDataBinding) {
            block.invokeVirtual(MethodHandle.class, "invokeExact", methodType.returnType(), methodType.parameterArray());
        }
        else {
            block.append(invoke(binding, functionName));
        }
        if (convention.getReturnConvention() == NULLABLE_RETURN) {
            Variable returnValue = scope.getOrCreateTempVariable(Boolean.class);
            block.putVariable(returnValue);
            block.append(result.set(and(isNotNull(returnValue), not(returnValue.cast(boolean.class)))));
            scope.releaseTempVariableForReuse(returnValue);
            return block;
        }
        block.putVariable(result);
        if (negated) {
            block.append(result.set(not(result)));
        }
        return block;
    }

    private BytecodeExpression argumentValue(int index, Scope scope, RowAccess row)
    {
        Expression argument = arguments.get(index);
        if (argument instanceof Reference reference) {
            return row.rawValue(fieldOf(reference, layout));
        }
        Constant constant = (Constant) argument;
        if (constant.type().getJavaType() == boolean.class) {
            return constantBoolean((Boolean) constant.value());
        }
        return scope.getVariable("constant_" + index);
    }

    private Optional<BinaryOperator<BytecodeExpression>> directLongComparison(List<Boolean> argumentNullable)
    {
        if (arguments.size() != 2 || argumentNullable.contains(true)) {
            return Optional.empty();
        }
        Type leftType = arguments.get(0).type();
        if (!leftType.equals(arguments.get(1).type()) || !isDirectLongComparisonValidType(leftType)) {
            return Optional.empty();
        }
        checkState(supportsRawRead(leftType), "Direct comparison type is not read from raw arrays: %s", leftType);
        CatalogSchemaFunctionName name = function.name();
        if (!isBuiltinFunctionName(name) || !isOperatorName(name.functionName())) {
            return Optional.empty();
        }
        return switch (unmangleOperator(name.functionName())) {
            case EQUAL -> Optional.of(BytecodeExpressions::equal);
            case LESS_THAN -> Optional.of(BytecodeExpressions::lessThan);
            case LESS_THAN_OR_EQUAL -> Optional.of(BytecodeExpressions::lessThanOrEqual);
            default -> Optional.empty();
        };
    }

    private static void generateConstructor(ClassDefinition classDefinition, CachedInstanceBinder cachedInstanceBinder, FieldDefinition inputChannelsField)
    {
        Parameter inputChannelsParam = arg("inputChannels", InputChannels.class);
        MethodDefinition constructorDefinition = classDefinition.declareConstructor(a(PUBLIC), inputChannelsParam);

        BytecodeBlock body = constructorDefinition.getBody();
        Variable thisVariable = constructorDefinition.getThis();

        body.comment("super();")
                .append(thisVariable)
                .invokeConstructor(Object.class);

        body.append(thisVariable.setField(inputChannelsField, inputChannelsParam));
        cachedInstanceBinder.generateInitializations(thisVariable, body);
        body.ret();
    }

    private static final class CachedInstanceBinder
    {
        private final ClassDefinition classDefinition;
        private final CallSiteBinder callSiteBinder;
        private Optional<FieldDefinition> field = Optional.empty();
        private Optional<MethodHandle> method = Optional.empty();

        public CachedInstanceBinder(ClassDefinition classDefinition, CallSiteBinder callSiteBinder)
        {
            this.classDefinition = requireNonNull(classDefinition, "classDefinition is null");
            this.callSiteBinder = requireNonNull(callSiteBinder, "callSiteBinder is null");
        }

        public FieldDefinition getCachedInstance(MethodHandle methodHandle)
        {
            if (field.isEmpty()) {
                field = Optional.of(classDefinition.declareField(a(PRIVATE, FINAL), "__cachedInstance", callSiteBinder.getAccessibleType(methodHandle.type().returnType())));
                method = Optional.of(methodHandle);
            }
            return field.get();
        }

        public void generateInitializations(Variable thisVariable, BytecodeBlock block)
        {
            if (field.isEmpty()) {
                return;
            }
            Binding binding = callSiteBinder.bind(method.orElseThrow());
            block.append(thisVariable.setField(field.get(), invoke(binding, "instance")));
        }
    }
}
