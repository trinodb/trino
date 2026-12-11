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
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.InputChannels;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.Binding;
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.gen.ClassTemplateCache;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RawBlockKind;
import io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.RawEvaluator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.equal;
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThan;
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThanOrEqual;
import static io.airlift.bytecode.instruction.Constant.loadBoolean;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.metadata.OperatorNameUtil.isOperatorName;
import static io.trino.metadata.OperatorNameUtil.unmangleOperator;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.DEFAULT_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.sql.gen.BytecodeUtils.invoke;
import static io.trino.sql.gen.BytecodeUtils.loadBindingHandle;
import static io.trino.sql.gen.BytecodeUtils.loadConstant;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.createClassInstance;
import static io.trino.sql.gen.columnar.ColumnarFilterCompiler.generateGetInputChannels;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.extractRawFieldKinds;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.generateFilterMethods;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.makeClassName;
import static java.lang.String.format;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

public class CallColumnarFilterGenerator
{
    private final ResolvedFunction function;
    private final List<Expression> arguments;
    private final Map<Symbol, Integer> layout;
    private final FunctionManager functionManager;

    public CallColumnarFilterGenerator(ResolvedFunction function, List<Expression> arguments, Map<Symbol, Integer> layout, FunctionManager functionManager)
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

        ScalarFunctionImplementation fullImplementation = findFullScalarFunctionImplementation(functionManager, function, arguments);
        List<Boolean> argumentNullable = function.functionNullability().getArgumentNullable();
        Optional<Map<Integer, RawBlockKind>> rawFieldKindsOptional = extractRawFieldKinds(arguments, layout, argumentNullable);

        Optional<OperatorType> directLongComparison = Optional.empty();
        ScalarFunctionImplementation primitiveImplementation = null;
        if (rawFieldKindsOptional.isPresent()) {
            directLongComparison = findDirectLongComparisonOperator(function, arguments);
            if (directLongComparison.isEmpty()) {
                ScalarFunctionImplementation candidate = tryFindPrimitiveImplementation();
                // CachedInstanceBinder binds a single instance per filter class; skip the raw path
                // if the two conventions use different instance factories (possible for connector functions).
                if (candidate != null && candidate.getInstanceFactory().equals(fullImplementation.getInstanceFactory())) {
                    primitiveImplementation = candidate;
                }
            }
        }

        Map<Integer, RawBlockKind> rawFieldKinds = null;
        BiConsumer<Scope, BytecodeBlock> rawSetup = null;
        RawEvaluator rawEvaluator = null;
        if (rawFieldKindsOptional.isPresent() && (directLongComparison.isPresent() || primitiveImplementation != null)) {
            Optional<OperatorType> resolvedDirectLongComparison = directLongComparison;
            ScalarFunctionImplementation resolvedPrimitiveImplementation = primitiveImplementation;
            rawFieldKinds = rawFieldKindsOptional.get();
            rawSetup = (scope, body) -> declareRawConstantLocals(callSiteBinder, scope, body);
            rawEvaluator = (scope, result, rawValueReader) -> generateRawEvaluation(
                    resolvedDirectLongComparison,
                    resolvedPrimitiveImplementation,
                    instanceFactory -> scope.getThis().getField(cachedInstanceBinder.getCachedInstance(instanceFactory)),
                    callSiteBinder,
                    scope,
                    rawValueReader,
                    result);
        }

        generateFilterMethods(
                classDefinition,
                arguments,
                layout,
                argumentNullable,
                rawFieldKinds,
                rawSetup,
                rawEvaluator,
                (scope, position, result) -> generateFullInvocation(
                        fullImplementation,
                        instanceFactory -> scope.getThis().getField(cachedInstanceBinder.getCachedInstance(instanceFactory)),
                        callSiteBinder,
                        function,
                        arguments,
                        layout,
                        scope,
                        position).putVariable(result));

        generateConstructor(classDefinition, cachedInstanceBinder, inputChannelsField);
        return classDefinition;
    }

    @Nullable
    private ScalarFunctionImplementation tryFindPrimitiveImplementation()
    {
        for (Expression argument : arguments) {
            if (!argument.type().getJavaType().isPrimitive()) {
                return null;
            }
        }
        InvocationConvention convention = new InvocationConvention(
                nCopies(arguments.size(), NEVER_NULL),
                function.functionNullability().isReturnNullable() ? DEFAULT_ON_NULL : FAIL_ON_NULL,
                true,
                true);
        return functionManager.getScalarFunctionImplementation(function, convention);
    }

    private void declareRawConstantLocals(CallSiteBinder binder, Scope scope, BytecodeBlock body)
    {
        for (int i = 0; i < arguments.size(); i++) {
            if (arguments.get(i) instanceof Constant constant && constant.type().getJavaType() != boolean.class) {
                Binding binding = binder.bind(constant.value(), constant.type().getJavaType());
                scope.declareVariable("rawConstant_" + i, body, loadConstant(binding));
            }
        }
    }

    private BytecodeNode generateRawEvaluation(
            Optional<OperatorType> directLongComparison,
            @Nullable ScalarFunctionImplementation primitiveImplementation,
            Function<MethodHandle, BytecodeNode> instanceFactory,
            CallSiteBinder binder,
            Scope scope,
            Function<Integer, BytecodeExpression> rawValueReader,
            Variable result)
    {
        if (directLongComparison.isPresent()) {
            BytecodeExpression left = rawArgumentExpression(0, scope, rawValueReader);
            BytecodeExpression right = rawArgumentExpression(1, scope, rawValueReader);
            BytecodeExpression comparison = switch (directLongComparison.get()) {
                case EQUAL -> equal(left, right);
                case LESS_THAN -> lessThan(left, right);
                case LESS_THAN_OR_EQUAL -> lessThanOrEqual(left, right);
                default -> throw new IllegalStateException("Unexpected operator: " + directLongComparison.get());
            };
            return result.set(comparison);
        }

        requireNonNull(primitiveImplementation, "primitiveImplementation is null");
        ImmutableList.Builder<BytecodeNode> argumentNodes = ImmutableList.builderWithExpectedSize(arguments.size());
        for (int i = 0; i < arguments.size(); i++) {
            argumentNodes.add(rawArgumentExpression(i, scope, rawValueReader));
        }
        return generateInvocation(
                primitiveImplementation,
                instanceFactory,
                binder,
                function.signature().getName().functionName(),
                scope,
                argumentNodes.build())
                .putVariable(result);
    }

    private BytecodeExpression rawArgumentExpression(int index, Scope scope, Function<Integer, BytecodeExpression> rawValueReader)
    {
        Expression argument = arguments.get(index);
        if (argument instanceof Reference reference) {
            Integer field = layout.get(Symbol.from(reference));
            checkState(field != null, "Reference not in layout: %s", reference.name());
            return rawValueReader.apply(field);
        }
        Constant constant = (Constant) argument;
        if (constant.type().getJavaType() == boolean.class) {
            return BytecodeExpressions.constantBoolean((Boolean) constant.value());
        }
        return scope.getVariable("rawConstant_" + index);
    }

    private static Optional<OperatorType> findDirectLongComparisonOperator(ResolvedFunction function, List<Expression> arguments)
    {
        if (arguments.size() != 2) {
            return Optional.empty();
        }
        Type leftType = arguments.get(0).type();
        if (!leftType.equals(arguments.get(1).type()) || !isDirectLongComparisonValidType(leftType)) {
            return Optional.empty();
        }
        CatalogSchemaFunctionName name = function.name();
        if (!isBuiltinFunctionName(name) || !isOperatorName(name.functionName())) {
            return Optional.empty();
        }
        OperatorType operatorType = unmangleOperator(name.functionName());
        return switch (operatorType) {
            case EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> Optional.of(operatorType);
            default -> Optional.empty();
        };
    }

    private static BytecodeBlock generateFullInvocation(
            ScalarFunctionImplementation implementation,
            Function<MethodHandle, BytecodeNode> instanceFactory,
            CallSiteBinder binder,
            ResolvedFunction function,
            List<Expression> arguments,
            Map<Symbol, Integer> layout,
            Scope scope,
            BytecodeExpression position)
    {
        ImmutableList.Builder<BytecodeNode> argumentNodes = ImmutableList.builderWithExpectedSize(arguments.size());
        for (Expression argumentExpression : arguments) {
            if (argumentExpression instanceof Reference reference) {
                Integer channel = layout.get(Symbol.from(reference));
                checkState(channel != null, "Reference not in layout: %s", reference.name());
                argumentNodes.add(generateInputReference(scope.getVariable("block_" + channel), position));
            }
            else if (argumentExpression instanceof Constant constant) {
                argumentNodes.add(generateConstant(binder, constant));
            }
            else {
                throw new UnsupportedOperationException(format("Unsupported argument expression: %s", argumentExpression));
            }
        }
        return generateInvocation(
                implementation,
                instanceFactory,
                binder,
                function.signature().getName().functionName(),
                scope,
                argumentNodes.build());
    }

    private static BytecodeBlock generateInvocation(
            ScalarFunctionImplementation implementation,
            Function<MethodHandle, BytecodeNode> instanceFactory,
            CallSiteBinder binder,
            String functionName,
            Scope scope,
            List<BytecodeNode> argumentNodes)
    {
        BytecodeBlock block = new BytecodeBlock()
                .setDescription("invoke " + functionName);

        Binding binding = binder.bind(implementation.getMethodHandle());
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
        for (BytecodeNode argumentNode : argumentNodes) {
            block.append(argumentNode);
        }
        if (classDataBinding) {
            block.invokeVirtual(MethodHandle.class, "invokeExact", methodType.returnType(), methodType.parameterArray());
        }
        else {
            block.append(invoke(binding, functionName));
        }
        return block;
    }

    private static ScalarFunctionImplementation findFullScalarFunctionImplementation(FunctionManager functionManager, ResolvedFunction resolvedFunction, List<Expression> arguments)
    {
        List<Boolean> argumentNullable = resolvedFunction.functionNullability().getArgumentNullable();
        ImmutableList.Builder<InvocationConvention.InvocationArgumentConvention> builder = ImmutableList.builderWithExpectedSize(arguments.size());
        for (int i = 0; i < arguments.size(); i++) {
            Expression argumentExpression = arguments.get(i);
            if (argumentExpression instanceof Reference) {
                builder.add(argumentNullable.get(i) ? BLOCK_POSITION : BLOCK_POSITION_NOT_NULL);
            }
            else if (argumentExpression instanceof Constant) {
                builder.add(NEVER_NULL);
            }
            else {
                throw new UnsupportedOperationException(format("Unsupported argument expression: %s", argumentExpression));
            }
        }

        InvocationConvention invocationConvention = new InvocationConvention(
                builder.build(),
                resolvedFunction.functionNullability().isReturnNullable() ? DEFAULT_ON_NULL : FAIL_ON_NULL,
                true,
                true);
        return functionManager.getScalarFunctionImplementation(resolvedFunction, invocationConvention);
    }

    private static BytecodeNode generateInputReference(BytecodeExpression block, BytecodeExpression position)
    {
        BytecodeBlock blockAndPosition = new BytecodeBlock();
        blockAndPosition.append(block);
        blockAndPosition.append(position);
        return blockAndPosition;
    }

    private static BytecodeNode generateConstant(CallSiteBinder callSiteBinder, Constant constant)
    {
        Object value = constant.value();
        Class<?> javaType = constant.type().getJavaType();

        // boolean constants stay as bytecode constants: the two values change control flow
        // shapes anyway and are part of the filter template key
        if (javaType == boolean.class) {
            BytecodeBlock block = new BytecodeBlock();
            if (isClassDumpEnabled()) {
                block.comment("constant " + constant.type().getTypeDescriptor());
            }
            return block.append(loadBoolean((Boolean) value));
        }

        // All other constants, including primitives, are class data constants, so the
        // generated bytecode depends only on the filter structure and can be shared
        // across filters that differ only in constant values
        Binding binding = callSiteBinder.bind(value, constant.type().getJavaType());

        return new BytecodeBlock()
                .setDescription("constant " + constant.type())
                .append(loadConstant(binding));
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
