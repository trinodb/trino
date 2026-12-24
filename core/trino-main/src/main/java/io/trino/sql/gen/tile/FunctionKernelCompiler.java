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
package io.trino.sql.gen.tile;

import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Shorts;
import com.google.common.primitives.SignedBytes;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.airlift.classfile.WhileLoop;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableCache;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.sql.gen.tile.TileStorage.storageOf;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.time.Duration.ofHours;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

/// Creates kernels that call ordinary scalar functions, so that a function needs no kernel of its own.
///
/// The class of a loop is generated for the function, not for the expression. Constant arguments are fields of the loop, so
/// expressions with other constants share the class. The cache has one class for each function and choice of the arguments that
/// are constants, up to a maximum size. The function includes its argument types, so `varchar` constants of different lengths do not
/// share a class.
public final class FunctionKernelCompiler
{
    private static final Set<Type> INTEGER_TYPES = ImmutableSet.of(TINYINT, SMALLINT, INTEGER, BIGINT);
    private static final Set<CatalogSchemaFunctionName> COMPARISONS = ImmutableSet.of(
            builtinFunctionName(EQUAL),
            builtinFunctionName(LESS_THAN),
            builtinFunctionName(LESS_THAN_OR_EQUAL));

    private final FunctionManager functionManager;
    @Nullable
    private final NonEvictableCache<LoopKey, MethodHandle> loopConstructors;
    @Nullable
    private final CacheStatsMBean cacheStats;

    private record LoopKey(ResolvedFunction function, List<Boolean> constantArguments) {}

    public FunctionKernelCompiler(FunctionManager functionManager, int cacheSize)
    {
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
        if (cacheSize > 0) {
            loopConstructors = buildNonEvictableCache(
                    CacheBuilder.newBuilder()
                            .recordStats()
                            .maximumSize(cacheSize)
                            // There are too few functions to reach the maximum size, and a class keeps the plugin of its function loaded
                            .expireAfterAccess(ofHours(1)));
            cacheStats = new CacheStatsMBean(loopConstructors);
        }
        else {
            loopConstructors = null;
            cacheStats = null;
        }
    }

    @Nullable
    public CacheStatsMBean getStats()
    {
        return cacheStats;
    }

    /// Returns true if a kernel can call the function with these arguments. Arguments that are not constants are operands.
    boolean isSupported(ResolvedFunction function, List<Expression> arguments)
    {
        FunctionNullability nullability = function.functionNullability();
        if (!function.deterministic() || (nullability.isReturnNullable() && !isComparison(function)) || nullability.getArgumentNullable().contains(true)) {
            return false;
        }

        BoundSignature signature = function.signature();
        if (!isOperandType(signature.getReturnType()) || isIntegerDivisionByConstant(signature, arguments)) {
            return false;
        }
        int operands = 0;
        for (int index = 0; index < arguments.size(); index++) {
            Type type = signature.getArgumentType(index);
            if (arguments.get(index) instanceof Constant constant) {
                if (constant.value() == null || isDecimal(type)) {
                    return false;
                }
            }
            else if (isOperandType(type)) {
                operands++;
            }
            else {
                return false;
            }
        }
        if (operands < 1 || operands > 2) {
            return false;
        }

        ScalarFunctionImplementation implementation;
        try {
            implementation = getImplementation(function);
        }
        catch (RuntimeException _) {
            // The function of a connector may only accept a block and position. The row-wise code raises any other failure.
            return false;
        }
        // A program is shared by all drivers and does not have a session
        return implementation.getInstanceFactory().isEmpty() &&
                !implementation.getMethodHandle().type().parameterList().contains(ConnectorSession.class);
    }

    /// The JIT compiler replaces an integer division by a constant in generated code, but a kernel has the constant in a field.
    private static boolean isIntegerDivisionByConstant(BoundSignature signature, List<Expression> arguments)
    {
        CatalogSchemaFunctionName name = signature.getName();
        return (name.equals(builtinFunctionName(DIVIDE)) || name.equals(builtinFunctionName(MODULO)) || name.equals(builtinFunctionName("mod"))) &&
                INTEGER_TYPES.contains(signature.getReturnType()) &&
                arguments.getLast() instanceof Constant;
    }

    /// Comparisons are declared to return null, but only do so for null arguments, and for structural types, which are not operands.
    private static boolean isComparison(ResolvedFunction function)
    {
        return COMPARISONS.contains(function.name());
    }

    /// Decimals are left to kernels of their own.
    private static boolean isDecimal(Type type)
    {
        return type instanceof DecimalType;
    }

    private static boolean isOperandType(Type type)
    {
        return !isDecimal(type) && storageOf(type).isPresent();
    }

    /// Creates the kernel for a supported function. The first operand is on the left, and the second one is on the right.
    ///
    /// @param onlyNeededRows whether an operand can have arbitrary values that are not null in rows that do not need the result
    TileKernel createKernel(ResolvedFunction function, List<Expression> arguments, boolean onlyNeededRows)
    {
        LoopKey key = new LoopKey(function, arguments.stream()
                .map(Constant.class::isInstance)
                .collect(toImmutableList()));
        List<Object> constants = arguments.stream()
                .filter(Constant.class::isInstance)
                .map(argument -> ((Constant) argument).value())
                .collect(toImmutableList());
        try {
            MethodHandle constructor;
            if (loopConstructors == null) {
                constructor = generateLoop(key);
            }
            else {
                constructor = uncheckedCacheGet(loopConstructors, key, () -> generateLoop(key));
            }
            return new FunctionKernel((FunctionLoop) constructor.invokeWithArguments(constants), onlyNeededRows);
        }
        catch (Throwable e) {
            throw new TrinoException(COMPILER_ERROR, "Could not create loop for " + function.signature(), e);
        }
    }

    private ScalarFunctionImplementation getImplementation(ResolvedFunction function)
    {
        int argumentCount = function.signature().getArgumentTypes().size();
        return functionManager.getScalarFunctionImplementation(function, new InvocationConvention(nCopies(argumentCount, NEVER_NULL), FAIL_ON_NULL, true, true));
    }

    private MethodHandle generateLoop(LoopKey key)
    {
        BoundSignature signature = key.function().signature();
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("FunctionLoop_" + signature.getName().functionName()))
                .access(PUBLIC, FINAL)
                .addInterface(FunctionLoop.class);

        ImmutableList.Builder<Argument> arguments = ImmutableList.builder();
        ImmutableList.Builder<Class<?>> argumentClasses = ImmutableList.builder();
        List<FieldDefinition> fields = new ArrayList<>();
        List<Class<?>> fieldClasses = new ArrayList<>();
        for (int index = 0; index < key.constantArguments().size(); index++) {
            Type type = signature.getArgumentType(index);
            Class<?> argumentClass = accessibleType(type.getJavaType());
            argumentClasses.add(argumentClass);
            if (key.constantArguments().get(index)) {
                FieldDefinition field = definition.field("constant" + index, argumentClass)
                        .access(PRIVATE, FINAL)
                        .build();
                fields.add(field);
                fieldClasses.add(argumentClass);
                arguments.add(new ConstantArgument(field));
            }
            else {
                arguments.add(new OperandArgument(storageOf(type).orElseThrow()));
            }
        }
        generateConstructor(definition, fields);

        Class<?> returnClass = signature.getReturnType().getJavaType();
        MethodHandle function = getImplementation(key.function()).getMethodHandle()
                .asType(methodType(returnClass, argumentClasses.build()));
        Loop loop = new Loop(function, arguments.build(), storageOf(signature.getReturnType()).orElseThrow());
        generateEvaluateAll(definition, loop);
        generateEvaluateSelected(definition, loop);
        return constructorMethodHandle(defineHiddenClass(definition.build(), FunctionLoop.class), fieldClasses.toArray(Class<?>[]::new));
    }

    private static void generateConstructor(ClassDefinition definition, List<FieldDefinition> fields)
    {
        Parameter[] parameters = fields.stream()
                .map(field -> arg(field.name(), field.type()))
                .toArray(Parameter[]::new);
        MethodDefinition constructor = definition.constructor(parameters)
                .access(PUBLIC);
        CodeBlock.Builder body = constructor.body().invokeSuperConstructor();
        for (int index = 0; index < parameters.length; index++) {
            body.append(constructor.thisVariable().setField(fields.get(index), parameters[index]));
        }
        body.ret();
    }

    /// ```
    /// for (int row = 0; row < length; row++) {
    ///     output[outputOffset + row] = function(left[leftOffset + row], right[rightOffset + row]);
    /// }
    /// ```
    private static void generateEvaluateAll(ClassDefinition definition, Loop loop)
    {
        Parameter length = arg("length", int.class);
        LoopMethod method = declareLoopMethod(definition, "evaluateAll", length, loop);
        Variable row = method.row();
        method.body()
                .append(ForLoop.builder()
                        .initialize(row.set(constantInt(0)))
                        .condition(row.lessThan(length))
                        .update(row.increment())
                        .body(method.evaluateRow())
                        .build())
                .ret();
    }

    /// ```
    /// for (int word = 0; word < rows.length; word++) {
    ///     for (long remaining = rows[word]; remaining != 0; remaining &= remaining - 1) {
    ///         int row = word * 64 + Long.numberOfTrailingZeros(remaining);
    ///         output[outputOffset + row] = function(left[leftOffset + row], right[rightOffset + row]);
    ///     }
    /// }
    /// ```
    private static void generateEvaluateSelected(ClassDefinition definition, Loop loop)
    {
        Parameter rows = arg("rows", long[].class);
        LoopMethod method = declareLoopMethod(definition, "evaluateSelected", rows, loop);
        Variable word = method.body().declare(int.class, "word");
        Variable remaining = method.body().declare(long.class, "remaining");
        method.body()
                .append(ForLoop.builder()
                        .initialize(word.set(constantInt(0)))
                        .condition(word.lessThan(rows.length()))
                        .update(word.increment())
                        .body(block(
                                remaining.set(rows.getElement(word)),
                                WhileLoop.builder()
                                        .condition(remaining.notEqual(constantLong(0)))
                                        .body(block(
                                                method.row().set(word.multiply(constantInt(Long.SIZE)).add(invokeStatic(Long.class, "numberOfTrailingZeros", int.class, remaining))),
                                                method.evaluateRow(),
                                                remaining.set(remaining.bitwiseAnd(remaining.subtract(constantLong(1))))))
                                        .build()))
                        .build())
                .ret();
    }

    private static LoopMethod declareLoopMethod(ClassDefinition definition, String name, Parameter rows, Loop loop)
    {
        Parameter left = arg("left", Object.class);
        Parameter leftOffset = arg("leftOffset", int.class);
        Parameter right = arg("right", Object.class);
        Parameter rightOffset = arg("rightOffset", int.class);
        Parameter output = arg("output", Object.class);
        Parameter outputOffset = arg("outputOffset", int.class);
        MethodDefinition method = definition.method(name, void.class, left, leftOffset, right, rightOffset, output, outputOffset, rows)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable row = body.declare(int.class, "row");

        BytecodeExpression[] arguments = new BytecodeExpression[loop.arguments().size()];
        boolean firstOperand = true;
        for (int index = 0; index < arguments.length; index++) {
            arguments[index] = switch (loop.arguments().get(index)) {
                case ConstantArgument(FieldDefinition field) -> body.declare(field.name(), method.thisVariable().getField(field));
                case OperandArgument(TileStorage storage) -> {
                    Parameter array = firstOperand ? left : right;
                    Parameter offset = firstOperand ? leftOffset : rightOffset;
                    firstOperand = false;
                    Variable values = body.declare(array.name() + "Values", array.cast(arrayClass(storage)));
                    yield readValue(storage, values.getElement(offset.add(row)), loop.function().type().parameterType(index));
                }
            };
        }
        Variable results = body.declare("results", output.cast(arrayClass(loop.resultStorage())));
        BytecodeExpression result = boundMethodHandle(loop.function()).invoke(arguments);
        return new LoopMethod(body, row, results.setElement(outputOffset.add(row), writeValue(loop.resultStorage(), result, loop.function().type().returnType())));
    }

    private static Class<?> arrayClass(TileStorage storage)
    {
        return switch (storage) {
            case BYTE -> byte[].class;
            case SHORT -> short[].class;
            case INT, BOOLEAN -> int[].class;
            case LONG -> long[].class;
            case INT128 -> throw new UnsupportedOperationException();
        };
    }

    private static BytecodeExpression readValue(TileStorage storage, BytecodeExpression element, Class<?> type)
    {
        return switch (storage) {
            case BYTE, SHORT, INT -> element.cast(long.class);
            case LONG -> type == double.class ? invokeStatic(Double.class, "longBitsToDouble", double.class, element) : element;
            case INT128 -> throw new UnsupportedOperationException();
            case BOOLEAN -> element.notEqual(constantInt(0));
        };
    }

    private static BytecodeExpression writeValue(TileStorage storage, BytecodeExpression value, Class<?> type)
    {
        return switch (storage) {
            // A type rejects a result that does not fit when it is written to a block, so the loop must fail too
            case BYTE -> invokeStatic(SignedBytes.class, "checkedCast", byte.class, value);
            case SHORT -> invokeStatic(Shorts.class, "checkedCast", short.class, value);
            case INT -> invokeStatic(Math.class, "toIntExact", int.class, value);
            // Every NaN has the same bits in a block
            case LONG -> type == double.class ? invokeStatic(Double.class, "doubleToLongBits", long.class, value) : value;
            case INT128 -> throw new UnsupportedOperationException();
            case BOOLEAN -> inlineIf(value, constantInt(-1), constantInt(0));
        };
    }

    private record Loop(MethodHandle function, List<Argument> arguments, TileStorage resultStorage) {}

    private sealed interface Argument {}

    private record ConstantArgument(FieldDefinition field)
            implements Argument {}

    private record OperandArgument(TileStorage storage)
            implements Argument {}

    /// The body of a loop method before its loop, the row variable, and the statement that evaluates that row.
    private record LoopMethod(CodeBlock.Builder body, Variable row, BytecodeExpression evaluateRow) {}
}
