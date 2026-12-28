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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.InputChannels;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.sql.gen.tile.TileKernel.NullRule;
import io.trino.sql.gen.tile.TileProgram.GuardCondition;
import io.trino.sql.gen.tile.TileProgram.GuardStep;
import io.trino.sql.gen.tile.TileProgram.KernelStep;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.gen.tile.TileProgram.Output;
import io.trino.sql.gen.tile.TileProgram.RemainingRowsStep;
import io.trino.sql.gen.tile.TileProgram.Scratch;
import io.trino.sql.gen.tile.TileProgram.SelectStep;
import io.trino.sql.gen.tile.TileProgram.Step;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IrUtils.FieldPath;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.Decimals.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Decimals.bigIntegerTenToNth;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.gen.tile.TileKernel.NullRule.ANY_NULL;
import static io.trino.sql.gen.tile.TileProgram.ALL_ROWS;
import static io.trino.sql.gen.tile.TileProgram.GuardCondition.IS_NOT_FALSE;
import static io.trino.sql.gen.tile.TileProgram.GuardCondition.IS_NOT_NULL;
import static io.trino.sql.gen.tile.TileProgram.GuardCondition.IS_NOT_TRUE;
import static io.trino.sql.gen.tile.TileProgram.GuardCondition.IS_NULL;
import static io.trino.sql.gen.tile.TileProgram.GuardCondition.IS_TRUE;
import static io.trino.sql.gen.tile.TileProgram.TILE_SIZE;
import static io.trino.sql.gen.tile.TileStorage.storageOf;
import static io.trino.sql.ir.IrUtils.collectFieldPath;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.sql.ir.IrUtils.stripReinterpret;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static java.lang.Double.doubleToLongBits;
import static java.util.Objects.requireNonNull;

/// Translates expressions to a [TileProgram], if there is a kernel for every operation in them. An operation that occurs more
/// than once is evaluated once if its result covers the rows that need it.
public final class TileProgramCompiler
{
    /// The largest number of nodes in an expression that is evaluated in tiles.
    ///
    /// Every operand of a `COALESCE` can take memory for each page, and adds to the compile time and the depth of the recursion in
    /// this class. A tile also evaluates each operand that any of its rows reaches, while the row-wise code stops at the first one
    /// that is not null.
    @VisibleForTesting
    public static final int MAX_EXPRESSION_SIZE = 128;

    /// The largest number of `WHEN` clauses in an expression that is evaluated in tiles, at every level together.
    ///
    /// Every clause adds a comparison, a guard and a selection for each row of a tile, while the row-wise code stops at the first
    /// clause that is true.
    private static final int MAX_WHEN_CLAUSES = 1;

    /// The largest number of `AND` and `OR` terms in an expression that is evaluated in tiles, at every level together. An
    /// `AND` inside of an `OR` is therefore always over the limit.
    ///
    /// A tile evaluates each term that any of its rows reaches, while the row-wise code stops at the first one that decides the
    /// result.
    private static final int MAX_LOGICAL_TERMS = 2;

    /// The smallest number of rows for which tiles are likely to be faster for `CASE`, `AND` and `OR`, which is a full tile.
    ///
    /// Tiles have a fixed cost for each page, for example for scratch space. These expressions save so little for each row that a
    /// smaller page does not make up for it. `COALESCE` has no minimum, because it saves enough with a few rows.
    @VisibleForTesting
    public static final int MIN_CONDITION_ROWS = TILE_SIZE;

    private final Map<Symbol, Integer> layout;
    private final FunctionKernelCompiler functionKernelCompiler;
    private final Function<Cast, ResolvedFunction> coercionResolver;
    private final List<Load> loads = new ArrayList<>();
    private final List<TileProgram.Constant> constants = new ArrayList<>();
    private final List<Scratch> scratch = new ArrayList<>();
    private final List<Scratch> freeScratch = new ArrayList<>();
    private final List<Step> steps = new ArrayList<>();
    /// The channels that the row-wise code reads for every row. It loads the others when a row needs them.
    private final Set<Integer> eagerChannels;
    private final Set<Expression> outputs = new HashSet<>();
    private final Set<Expression> repeated = new HashSet<>();
    /// The expressions with a use that needs every row. Their other uses share that result, even if they need fewer rows.
    private final Set<Expression> neededForEveryRow = new HashSet<>();
    /// The guards for operands that keep their register, so that uses with the same condition can share results.
    private final Map<GuardKey, Integer> guards = new HashMap<>();
    /// The registers of outputs and repeated expressions, which are not reused. An output can also be an operation that the
    /// compiler adds, such as the first two operands of another `COALESCE`.
    private final Map<GuardedExpression, Integer> retained = new HashMap<>();
    /// The registers of output blocks. Their offset is not 0.
    private final Map<Integer, TileStorage> blockRegisters = new HashMap<>();
    private boolean conditional;
    private int minRows;
    private int registerCount;
    private int guardCount = ALL_ROWS + 1;

    private TileProgramCompiler(
            List<Expression> expressions,
            Map<Symbol, Integer> layout,
            FunctionKernelCompiler functionKernelCompiler,
            Function<Cast, ResolvedFunction> coercionResolver)
    {
        this.layout = requireNonNull(layout, "layout is null");
        this.functionKernelCompiler = requireNonNull(functionKernelCompiler, "functionKernelCompiler is null");
        this.coercionResolver = requireNonNull(coercionResolver, "coercionResolver is null");
        InputChannels inputChannels = rewritePageFieldsToInputParameters(new Row(expressions), layout).inputChannels();
        eagerChannels = IntStream.range(0, inputChannels.size())
                .filter(inputChannels::isEagerlyLoaded)
                .mapToObj(inputChannels.getInputChannels()::get)
                .collect(toImmutableSet());
    }

    /// Returns empty if the expression is over a limit, or if any part of it is not supported, because a program evaluates the
    /// whole expression.
    ///
    /// @param coercionResolver returns the function that evaluates a cast
    public static Optional<TileProgram> compileTileProgram(
            Expression expression,
            Map<Symbol, Integer> layout,
            FunctionKernelCompiler functionKernelCompiler,
            Function<Cast, ResolvedFunction> coercionResolver)
    {
        return compileTileProgram(ImmutableList.of(expression), layout, functionKernelCompiler, coercionResolver);
    }

    /// Compiles one program with an output for each expression. Also returns empty if two of the outputs are the same operation.
    static Optional<TileProgram> compileTileProgram(
            List<Expression> expressions,
            Map<Symbol, Integer> layout,
            FunctionKernelCompiler functionKernelCompiler,
            Function<Cast, ResolvedFunction> coercionResolver)
    {
        if (expressions.stream().anyMatch(TileProgramCompiler::isOverLimit)) {
            return Optional.empty();
        }
        return new TileProgramCompiler(expressions, layout, functionKernelCompiler, coercionResolver).compile(expressions);
    }

    private static boolean isOverLimit(Expression expression)
    {
        Deque<Expression> remaining = new ArrayDeque<>();
        remaining.push(expression);
        int whenClauses = 0;
        int logicalTerms = 0;
        for (int size = 0; size < MAX_EXPRESSION_SIZE; size++) {
            Expression next = remaining.pop();
            if (next instanceof Case caseExpression) {
                whenClauses += caseExpression.whenClauses().size();
                if (whenClauses > MAX_WHEN_CLAUSES) {
                    return true;
                }
            }
            else if (next instanceof Logical logical) {
                logicalTerms += logical.terms().size();
                if (logicalTerms > MAX_LOGICAL_TERMS) {
                    return true;
                }
            }
            remaining.addAll(next.children());
            if (remaining.isEmpty()) {
                return false;
            }
        }
        return true;
    }

    private Optional<TileProgram> compile(List<Expression> expressions)
    {
        Set<Expression> visited = new HashSet<>();
        for (Expression expression : expressions) {
            // TODO: let equal outputs share one result, so that the projections of the group still share their work
            if (!outputs.add(stripReinterpret(expression))) {
                return Optional.empty();
            }
            findRepeated(expression, visited);
            findNeededForEveryRow(expression);
        }

        List<Output> programOutputs = new ArrayList<>();
        for (Expression expression : expressions) {
            Expression output = stripReinterpret(expression);
            if (output instanceof Reference || output instanceof FieldReference || output instanceof Constant) {
                return Optional.empty();
            }
            OptionalInt register = compileOperand(expression, ALL_ROWS);
            if (register.isEmpty()) {
                return Optional.empty();
            }
            TileStorage storage = storageOf(expression.type()).orElseThrow();
            programOutputs.add(new Output(outputRegister(register.orElseThrow(), storage), storage, expression.type()));
        }
        if (loads.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new TileProgram(registerCount, guardCount, loads, constants, scratch, steps, programOutputs, conditional, minRows));
    }

    /// Returns the register for the output block. The rows of a tile do not start at offset 0 of the block, so a kernel that needs
    /// offset 0 writes to scratch space, which is copied.
    private int outputRegister(int register, TileStorage storage)
    {
        if (storage == TileStorage.BOOLEAN || blockRegisters.containsKey(register)) {
            return register;
        }
        checkState(storage != TileStorage.INT128, "A copied result cannot be stored as INT128");
        int output = registerCount++;
        blockRegisters.put(output, storage);
        addStep(copy(register), output);
        return output;
    }

    private static KernelOperation copy(int register)
    {
        return new KernelOperation(new CopyKernel(), register, register, ALL_ROWS, ALL_ROWS);
    }

    private void findRepeated(Expression root, Set<Expression> visited)
    {
        Expression expression = stripReinterpret(root);
        if (!visited.add(expression)) {
            repeated.add(expression);
            return;
        }
        expression.children().forEach(child -> findRepeated(child, visited));
    }

    /// The result can depend on the order of the projections. This skips an operand that calls a function, unless it already knows that
    /// every row needs the function. Another use of the operand can then evaluate it a second time, which does not change any value.
    private void findNeededForEveryRow(Expression root)
    {
        Expression expression = stripReinterpret(root);
        if (!neededForEveryRow.add(expression)) {
            return;
        }
        switch (expression) {
            case Call call -> {
                List<Expression> operands = call.arguments().stream()
                        .filter(argument -> !(argument instanceof Constant constant && constant.value() != null))
                        .collect(toImmutableList());
                for (int index = 0; index < operands.size(); index++) {
                    // Only a null in an earlier operand makes a row skip this one
                    // TODO: share f(b) between projections such as a + f(b) and x + f(b), which each call it for most rows
                    if (index == 0 || !isSkippedForNull(operands.get(index))) {
                        findNeededForEveryRow(operands.get(index));
                    }
                }
            }
            case Cast cast -> findNeededForEveryRow(cast.expression());
            case Coalesce coalesce -> findNeededForEveryRow(firstOperand(coalesce));
            case IsNull isNull -> findNeededForEveryRow(isNull.value());
            case Logical logical -> findNeededForEveryRow(logical.terms().getFirst());
            case Case caseExpression -> findNeededForEveryRow(caseExpression.whenClauses().getFirst().operand());
            default -> {}
        }
    }

    /// Returns the register with the value of the expression for the rows of the guard.
    private OptionalInt compileOperand(Expression expression, int guard)
    {
        Optional<TileStorage> storage = storageOf(expression.type());
        if (storage.isEmpty()) {
            return OptionalInt.empty();
        }
        if (expression instanceof Reference || expression instanceof FieldReference) {
            return compileLoad(expression);
        }
        if (expression instanceof Constant constant) {
            return OptionalInt.of(constantRegister(storage.orElseThrow(), storedValue(constant), constant.value() == null));
        }
        if (expression instanceof Cast cast && cast.kind() == Cast.Kind.REINTERPRET) {
            if (!storageOf(cast.expression().type()).equals(storage)) {
                return OptionalInt.empty();
            }
            return compileOperand(cast.expression(), guard);
        }

        if (neededForEveryRow.contains(expression)) {
            guard = ALL_ROWS;
        }
        // A result is only complete for the rows of its guard
        GuardedExpression guarded = new GuardedExpression(expression, guard);
        Integer retainedRegister = retained.getOrDefault(new GuardedExpression(expression, ALL_ROWS), retained.get(guarded));
        if (retainedRegister != null) {
            return OptionalInt.of(retainedRegister);
        }

        Optional<Operation> operation = compileOperation(expression, guard);
        if (operation.isEmpty()) {
            return OptionalInt.empty();
        }
        boolean isOutput = guard == ALL_ROWS && outputs.contains(expression);
        int output;
        // Booleans are converted to the bits of a block at the end of the tile
        if (isOutput && storage.orElseThrow() != TileStorage.BOOLEAN && !needsZeroOffsets(operation.orElseThrow())) {
            output = registerCount++;
            blockRegisters.put(output, storage.orElseThrow());
        }
        else {
            output = scratchRegister(storage.orElseThrow());
        }
        if (isOutput || repeated.contains(expression)) {
            retained.put(guarded, output);
        }
        addStep(operation.orElseThrow(), output);
        return OptionalInt.of(output);
    }

    private OptionalInt compileLoad(Expression expression)
    {
        FieldPath path = collectFieldPath(expression);
        if (!(path.base() instanceof Reference reference)) {
            return OptionalInt.empty();
        }
        Integer channel = layout.get(Symbol.from(reference));
        if (channel == null) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(loadRegister(channel, path.fields()));
    }

    private Optional<Operation> compileOperation(Expression expression, int guard)
    {
        return switch (expression) {
            case Call call when call.arguments().size() == 2 -> compileCall(call, guard);
            case Call call when call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME)) -> compileUnary(new NotKernel(), call.arguments().getFirst(), guard);
            case IsNull isNull -> compileUnary(new IsNullKernel(), isNull.value(), guard);
            case Logical logical -> compileLogical(logical, guard);
            case Case caseExpression -> compileCase(caseExpression, guard);
            case Call call -> compileFunction(call.function(), call.arguments(), guard);
            case Cast cast when cast.kind() == Cast.Kind.CONVERT -> compileCast(cast, guard);
            case Coalesce coalesce -> compileCoalesce(coalesce, guard);
            default -> Optional.empty();
        };
    }

    /// Compiles a function without a kernel of its own to a generated loop that calls it.
    private Optional<Operation> compileFunction(ResolvedFunction function, List<Expression> arguments, int guard)
    {
        if (!functionKernelCompiler.isSupported(function, arguments)) {
            return Optional.empty();
        }
        TileKernel kernel = functionKernelCompiler.createKernel(function, arguments, arguments.stream().anyMatch(this::mergesSkippedRows));
        List<Expression> operands = arguments.stream()
                .filter(argument -> !(argument instanceof Constant))
                .collect(toImmutableList());
        if (operands.size() == 1) {
            return compileUnary(kernel, operands.getFirst(), guard);
        }
        return compileBinary(kernel, operands.getFirst(), operands.getLast(), guard);
    }

    private Optional<Operation> compileCall(Call call, int guard)
    {
        CatalogSchemaFunctionName name = call.function().name();
        Expression left = call.arguments().getFirst();
        Expression right = call.arguments().getLast();
        if (call.type() instanceof DecimalType resultType && !resultType.isShort() &&
                left.type() instanceof DecimalType leftType &&
                right.type() instanceof DecimalType rightType) {
            if (name.equals(builtinFunctionName(ADD)) || name.equals(builtinFunctionName(SUBTRACT))) {
                return compileLongDecimalSum(name.equals(builtinFunctionName(ADD)), left, right, resultType, guard);
            }
            if (name.equals(builtinFunctionName(MULTIPLY)) && !(leftType.isShort() && rightType.isShort())) {
                return compileLongDecimalProduct(left, right, resultType, guard);
            }
            if (name.equals(builtinFunctionName(DIVIDE))) {
                return compileLongDecimalQuotient(left, right, resultType, guard);
            }
        }
        if ((name.equals(builtinFunctionName(ADD)) || name.equals(builtinFunctionName(SUBTRACT))) &&
                call.type() instanceof DecimalType resultType && resultType.isShort() &&
                left.type() instanceof DecimalType leftType && leftType.isShort() &&
                right.type() instanceof DecimalType rightType && rightType.isShort()) {
            left = scaleConstant(left, resultType.getScale());
            right = scaleConstant(right, resultType.getScale());
        }

        Optional<TileKernel> kernel = arithmeticKernel(name, left.type(), right.type(), call.type());
        if (kernel.isEmpty()) {
            kernel = comparisonKernel(name, left.type(), right.type());
        }
        if (kernel.isEmpty()) {
            return compileFunction(call.function(), call.arguments(), guard);
        }
        return compileBinary(kernel.orElseThrow(), left, right, guard);
    }

    /// Adds or subtracts after scaling both operands to the larger of their scales. The scale of the result can be smaller,
    /// but an intermediate value that does not fit in 128 bits is an error even if the result would fit.
    private Optional<Operation> compileLongDecimalSum(boolean add, Expression left, Expression right, DecimalType resultType, int guard)
    {
        int scale = Math.max(((DecimalType) left.type()).getScale(), ((DecimalType) right.type()).getScale());
        if (resultType.getScale() > scale) {
            return Optional.empty();
        }
        OptionalInt leftRegister = compileScaledOperand(left, scale, guard);
        if (leftRegister.isEmpty()) {
            return Optional.empty();
        }
        int rightGuard = guardRightOperand(ANY_NULL, leftRegister.orElseThrow(), right, guard);
        OptionalInt rightRegister = compileScaledOperand(right, scale, rightGuard);
        if (rightRegister.isEmpty()) {
            return Optional.empty();
        }
        Int128 limit = resultType.getScale() < scale ? Int128.MAX_VALUE : maxUnscaledValue(resultType);
        TileKernel kernel = add ? new LongDecimalAddKernel(limit) : new LongDecimalSubtractKernel(limit);
        return Optional.of(scaleDown(new KernelOperation(kernel, leftRegister.orElseThrow(), rightRegister.orElseThrow(), guard, rightGuard), scale, resultType));
    }

    /// Returns the register with the value of a decimal expression as a long decimal with the given scale.
    private OptionalInt compileScaledOperand(Expression expression, int scale, int guard)
    {
        DecimalType type = (DecimalType) expression.type();
        int scaleIncrease = scale - type.getScale();
        if (expression instanceof Constant constant && constant.value() != null) {
            BigInteger unscaledValue = type.isShort() ? BigInteger.valueOf((long) constant.value()) : ((Int128) constant.value()).toBigInteger();
            BigInteger scaledValue = unscaledValue.multiply(bigIntegerTenToNth(scaleIncrease));
            if (scaledValue.abs().compareTo(Int128.MAX_VALUE.toBigInteger()) > 0) {
                return OptionalInt.empty();
            }
            return OptionalInt.of(constantRegister(TileStorage.INT128, Int128.valueOf(scaledValue), false));
        }

        OptionalInt operand = compileOperand(expression, guard);
        if (operand.isEmpty()) {
            return OptionalInt.empty();
        }
        if (type.isShort()) {
            return OptionalInt.of(addIntermediateStep(new LongScaleUpToLongDecimalKernel(scaleIncrease, Int128.MAX_VALUE), operand.orElseThrow(), TileStorage.INT128, guard));
        }
        if (scaleIncrease > 0) {
            return OptionalInt.of(addIntermediateStep(new LongDecimalScaleUpKernel(scaleIncrease, Int128.MAX_VALUE), operand.orElseThrow(), TileStorage.INT128, guard));
        }
        return operand;
    }

    /// Multiplies two decimals, of which at least one is long.
    private Optional<Operation> compileLongDecimalProduct(Expression left, Expression right, DecimalType resultType, int guard)
    {
        DecimalType leftType = (DecimalType) left.type();
        DecimalType rightType = (DecimalType) right.type();
        int scale = leftType.getScale() + rightType.getScale();
        if (resultType.getScale() > scale) {
            return Optional.empty();
        }
        OptionalInt leftRegister = compileOperand(left, guard);
        if (leftRegister.isEmpty()) {
            return Optional.empty();
        }
        // The row-wise code evaluates the left operand first, so the operands stay in this order
        int rightGuard = guardRightOperand(ANY_NULL, leftRegister.orElseThrow(), right, guard);
        OptionalInt rightRegister = compileOperand(right, rightGuard);
        if (rightRegister.isEmpty()) {
            return Optional.empty();
        }
        Int128 limit = resultType.getScale() < scale ? Int128.MAX_VALUE : maxUnscaledValue(resultType);
        TileKernel kernel = leftType.isShort() || rightType.isShort() ? new LongDecimalMultiplyShortKernel(limit, leftType.isShort()) : new LongDecimalMultiplyKernel(limit);
        return Optional.of(scaleDown(new KernelOperation(kernel, leftRegister.orElseThrow(), rightRegister.orElseThrow(), guard, rightGuard), scale, resultType));
    }

    /// Divides after scaling the dividend, so that the quotient has the scale of the result. A scaled dividend that does not fit
    /// in 128 bits can have a valid quotient, but the scaling step reports it, so the row-wise code evaluates the page.
    private Optional<Operation> compileLongDecimalQuotient(Expression left, Expression right, DecimalType resultType, int guard)
    {
        int leftScale = ((DecimalType) left.type()).getScale();
        int rightScale = ((DecimalType) right.type()).getScale();
        int scaleIncrease = resultType.getScale() - leftScale + rightScale;
        // The row-wise code cannot scale by 38 digits or more, and fails for every row without a null, even for a zero dividend
        if (scaleIncrease < 0 || scaleIncrease >= MAX_PRECISION) {
            return Optional.empty();
        }
        OptionalInt leftRegister = compileScaledOperand(left, leftScale + scaleIncrease, guard);
        if (leftRegister.isEmpty()) {
            return Optional.empty();
        }
        int rightGuard = guardRightOperand(ANY_NULL, leftRegister.orElseThrow(), right, guard);
        OptionalInt rightRegister = compileScaledOperand(right, rightScale, rightGuard);
        if (rightRegister.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new KernelOperation(new LongDecimalDivideKernel(maxUnscaledValue(resultType)), leftRegister.orElseThrow(), rightRegister.orElseThrow(), guard, rightGuard));
    }

    /// Rounds the long decimal result of an operation if its scale is larger than that of the result type.
    private KernelOperation scaleDown(KernelOperation operation, int scale, DecimalType resultType)
    {
        if (resultType.getScale() == scale) {
            return operation;
        }
        int register = addIntermediateStep(operation, TileStorage.INT128);
        return new KernelOperation(new LongDecimalScaleDownKernel(scale - resultType.getScale(), maxUnscaledValue(resultType)), register, register, operation.guard(), operation.guard());
    }

    private static Int128 maxUnscaledValue(DecimalType type)
    {
        return Int128.valueOf(bigIntegerTenToNth(type.getPrecision()).subtract(BigInteger.ONE));
    }

    /// Three operands are evaluated as `COALESCE(COALESCE(a, b), c)`, and so on.
    private Optional<Operation> compileCoalesce(Coalesce coalesce, int guard)
    {
        conditional = true;
        Optional<TileKernel> kernel = coalesceKernel(coalesce.type());
        if (kernel.isEmpty()) {
            return Optional.empty();
        }
        return compileBinary(kernel.orElseThrow(), firstOperand(coalesce), coalesce.operands().getLast(), guard);
    }

    private static Expression firstOperand(Coalesce coalesce)
    {
        List<Expression> operands = coalesce.operands();
        if (operands.size() == 2) {
            return operands.getFirst();
        }
        return new Coalesce(operands.subList(0, operands.size() - 1));
    }

    private Optional<Operation> compileLogical(Logical logical, int guard)
    {
        conditional = true;
        minRows = MIN_CONDITION_ROWS;
        if (logical.terms().size() != 2) {
            return Optional.empty();
        }
        TileKernel kernel = switch (logical.operator()) {
            case AND -> new AndKernel();
            case OR -> new OrKernel();
        };
        return compileBinary(kernel, logical.terms().getFirst(), logical.terms().getLast(), guard);
    }

    private Optional<Operation> compileCase(Case expression, int guard)
    {
        conditional = true;
        minRows = MIN_CONDITION_ROWS;
        Optional<TileSelectKernel> kernel = selectKernel(expression.type());
        if (kernel.isEmpty()) {
            return Optional.empty();
        }
        if (expression.whenClauses().size() != 1) {
            return Optional.empty();
        }
        WhenClause clause = getOnlyElement(expression.whenClauses());
        OptionalInt condition = compileOperand(clause.operand(), guard);
        if (condition.isEmpty()) {
            return Optional.empty();
        }

        Expression left = clause.result();
        int leftGuard = isAvailable(left) ? guard : addGuard(guard, condition.orElseThrow(), IS_TRUE);
        OptionalInt leftRegister = compileOperand(left, leftGuard);
        if (leftRegister.isEmpty()) {
            return Optional.empty();
        }

        Expression right = expression.defaultValue();
        int rightGuard = guard;
        if (!isAvailable(right)) {
            GuardKey key = new GuardKey(guard, condition.orElseThrow(), IS_NOT_TRUE);
            rightGuard = leftGuard == guard ? addGuard(key) : addGuard(key, newGuard -> new RemainingRowsStep(guard, leftGuard, newGuard));
        }
        OptionalInt rightRegister = compileOperand(right, rightGuard);
        if (rightRegister.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new SelectOperation(
                kernel.orElseThrow(),
                condition.orElseThrow(),
                leftRegister.orElseThrow(),
                rightRegister.orElseThrow(),
                guard,
                leftGuard,
                rightGuard));
    }

    private Optional<Operation> compileBinary(TileKernel kernel, Expression left, Expression right, int guard)
    {
        OptionalInt leftRegister = compileOperand(left, guard);
        if (leftRegister.isEmpty()) {
            return Optional.empty();
        }
        int rightGuard = guardRightOperand(kernel.nullRule(), leftRegister.orElseThrow(), right, guard);
        OptionalInt rightRegister = compileOperand(right, rightGuard);
        if (rightRegister.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new KernelOperation(kernel, leftRegister.orElseThrow(), rightRegister.orElseThrow(), guard, rightGuard));
    }

    /// Returns the guard for the right operand, which the row-wise code only evaluates if the left one does not decide the result.
    private int guardRightOperand(NullRule nullRule, int left, Expression right, int guard)
    {
        return switch (nullRule) {
            case ANY_NULL -> isSkippedForNull(right) ? addGuard(guard, left, IS_NOT_NULL) : guard;
            case BOTH_NULL -> isAvailable(right) ? guard : addGuard(guard, left, IS_NULL);
            case AND -> isAvailable(right) ? guard : addGuard(guard, left, IS_NOT_FALSE);
            case OR -> isAvailable(right) ? guard : addGuard(guard, left, IS_NOT_TRUE);
            case NEVER_NULL -> guard;
        };
    }

    /// Returns true if an argument of a call is not evaluated for rows where an earlier one is null. Few rows are like that, so
    /// the argument is evaluated for all of them if that is cheap and does not load a column. A failure in a row that skips it
    /// makes the generated projection evaluate the page.
    private boolean isSkippedForNull(Expression argument)
    {
        return readsLazyColumn(argument) || callsFunction(argument);
    }

    private int addGuard(int parent, int operand, GuardCondition condition)
    {
        return addGuard(new GuardKey(parent, operand, condition));
    }

    private int addGuard(GuardKey key)
    {
        return addGuard(key, guard -> new GuardStep(key.parent(), key.operand(), key.condition(), guard));
    }

    /// @param createStep creates the step that computes the guard with the given number
    private int addGuard(GuardKey key, IntFunction<Step> createStep)
    {
        Integer existing = guards.get(key);
        if (existing != null) {
            return existing;
        }
        int guard = guardCount++;
        steps.add(createStep.apply(guard));
        // Another result can replace the one in a scratch register
        if (retained.containsValue(key.operand()) || scratch.stream().noneMatch(register -> register.register() == key.operand())) {
            guards.put(key, guard);
        }
        return guard;
    }

    /// Returns true if reading the operand takes no step and does not load a column early.
    private boolean isAvailable(Expression operand)
    {
        return switch (operand) {
            case Constant _ -> true;
            case Reference _, FieldReference _ -> !readsLazyColumn(operand);
            case Cast cast when cast.kind() == Cast.Kind.REINTERPRET -> isAvailable(cast.expression());
            default -> false;
        };
    }

    /// Returns true if the expression merges values that are only computed for some rows. If its result is not needed for a row, the row
    /// can have an arbitrary value then, and does not look null. This includes the operand that decides the merge, because the merge
    /// can remove its nulls.
    private boolean mergesSkippedRows(Expression expression)
    {
        Stream<Expression> skippedOperands = switch (expression) {
            case Coalesce coalesce -> coalesce.operands().stream().skip(1);
            case Case caseExpression -> Stream.concat(caseExpression.whenClauses().stream().map(WhenClause::result), Stream.of(caseExpression.defaultValue()));
            case Logical logical -> logical.terms().stream().skip(1);
            default -> Stream.empty();
        };
        boolean decidingOperandSkipsRows = switch (expression) {
            case Coalesce _, Case _, Logical _ -> skipsRows(expression);
            default -> false;
        };
        return decidingOperandSkipsRows || !skippedOperands.allMatch(this::isAvailable) || expression.children().stream().anyMatch(this::mergesSkippedRows);
    }

    /// Returns true if a row that does not need the expression can have no value, but does not look null. A function is not called for
    /// such a row. A call with a lazy argument is not evaluated at all if an earlier argument is null in every row that needs it.
    private boolean skipsRows(Expression expression)
    {
        return callsFunction(expression) ||
                preOrder(expression).anyMatch(part -> part instanceof Call call && call.arguments().stream().skip(1).anyMatch(this::readsLazyColumn));
    }

    private boolean readsLazyColumn(Expression expression)
    {
        if (expression instanceof Reference reference) {
            return !eagerChannels.contains(layout.get(Symbol.from(reference)));
        }
        return expression.children().stream().anyMatch(this::readsLazyColumn);
    }

    /// Returns true if a part of the expression has no handwritten kernel. Its function can be expensive. Decimals always have
    /// handwritten kernels. An expression that is evaluated for every row anyway does not count.
    private boolean callsFunction(Expression expression)
    {
        if (neededForEveryRow.contains(expression)) {
            return false;
        }
        boolean isFunction = switch (expression) {
            case Call call when call.type() instanceof DecimalType -> false;
            case Call call -> !hasKernel(call);
            case Cast cast when cast.type() instanceof DecimalType || isLongDecimalToInteger(cast) -> false;
            case Cast cast -> cast.kind() == Cast.Kind.CONVERT && castKernel(cast.expression().type(), cast.type()).isEmpty();
            default -> false;
        };
        return isFunction || expression.children().stream().anyMatch(this::callsFunction);
    }

    private static boolean isLongDecimalToInteger(Cast cast)
    {
        return cast.expression().type() instanceof DecimalType source && !source.isShort() && cast.type().equals(INTEGER);
    }

    private static boolean hasKernel(Call call)
    {
        CatalogSchemaFunctionName name = call.function().name();
        if (name.equals(builtinFunctionName(NOT_FUNCTION_NAME))) {
            return true;
        }
        if (call.arguments().size() != 2) {
            return false;
        }
        Type left = call.arguments().getFirst().type();
        Type right = call.arguments().getLast().type();
        return arithmeticKernel(name, left, right, call.type()).isPresent() || comparisonKernel(name, left, right).isPresent();
    }

    private Optional<Operation> compileCast(Cast cast, int guard)
    {
        Type source = cast.expression().type();
        if (cast.type() instanceof DecimalType target &&
                (source.equals(BIGINT) || source instanceof DecimalType || (source.equals(INTEGER) && !target.isShort()))) {
            return compileDecimalCast(cast.expression(), target, guard);
        }
        if (source instanceof DecimalType decimalType && isLongDecimalToInteger(cast)) {
            return compileLongDecimalToInteger(cast.expression(), decimalType.getScale(), guard);
        }

        Optional<TileKernel> kernel = castKernel(cast.expression().type(), cast.type());
        if (kernel.isEmpty()) {
            return compileFunction(coercionResolver.apply(cast), ImmutableList.of(cast.expression()), guard);
        }
        return compileUnary(kernel.orElseThrow(), cast.expression(), guard);
    }

    private Optional<Operation> compileUnary(TileKernel kernel, Expression expression, int guard)
    {
        OptionalInt operand = compileOperand(expression, guard);
        if (operand.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new KernelOperation(kernel, operand.orElseThrow(), operand.orElseThrow(), guard, guard));
    }

    private static Object storedValue(Constant constant)
    {
        return switch (constant.value()) {
            case null -> constant.type() instanceof DecimalType type && !type.isShort() ? Int128.ZERO : 0L;
            case Boolean value -> value ? -1L : 0L;
            case Long value -> value;
            case Double value -> doubleToLongBits(value);
            case Int128 value -> value;
            default -> throw new IllegalArgumentException("Unsupported constant: " + constant);
        };
    }

    private Optional<Operation> compileDecimalCast(Expression expression, DecimalType target, int guard)
    {
        Type source = expression.type();
        boolean isLongDecimalSource = source instanceof DecimalType decimalType && !decimalType.isShort();
        int sourceScale = source instanceof DecimalType decimalType ? decimalType.getScale() : 0;
        int scaleIncrease = target.getScale() - sourceScale;
        if (!isLongDecimalSource && target.isShort() && scaleIncrease < 0) {
            return Optional.empty();
        }

        OptionalInt operand = compileOperand(expression, guard);
        if (operand.isEmpty()) {
            return Optional.empty();
        }
        int register = operand.orElseThrow();
        if (source.equals(INTEGER)) {
            register = addIntermediateStep(new IntegerToBigintKernel(), register, TileStorage.LONG, guard);
        }
        if (!isLongDecimalSource && target.isShort()) {
            return Optional.of(new KernelOperation(new LongScaleUpToShortDecimalKernel(scaleIncrease, target), register, register, guard, guard));
        }

        Int128 limit = maxUnscaledValue(target);
        TileKernel kernel;
        if (scaleIncrease >= 0) {
            kernel = isLongDecimalSource ? new LongDecimalScaleUpKernel(scaleIncrease, limit) : new LongScaleUpToLongDecimalKernel(scaleIncrease, limit);
        }
        else {
            if (!isLongDecimalSource) {
                register = addIntermediateStep(new LongScaleUpToLongDecimalKernel(0, Int128.MAX_VALUE), register, TileStorage.INT128, guard);
            }
            kernel = new LongDecimalScaleDownKernel(-scaleIncrease, limit);
        }

        if (target.isShort()) {
            // TODO: use one kernel that checks the range and writes a long, instead of a long decimal in scratch space
            register = addIntermediateStep(kernel, register, TileStorage.INT128, guard);
            kernel = new LongDecimalToShortKernel();
        }
        return Optional.of(new KernelOperation(kernel, register, register, guard, guard));
    }

    private Optional<Operation> compileLongDecimalToInteger(Expression expression, int scale, int guard)
    {
        OptionalInt operand = compileOperand(expression, guard);
        if (operand.isEmpty()) {
            return Optional.empty();
        }
        int register = operand.orElseThrow();
        if (scale > 0) {
            register = addIntermediateStep(new LongDecimalScaleDownKernel(scale, Int128.MAX_VALUE), register, TileStorage.INT128, guard);
        }
        return Optional.of(new KernelOperation(new LongDecimalToIntegerKernel(), register, register, guard, guard));
    }

    /// Scales a constant operand of a short decimal sum once, instead of for every row. The scaled value fits in a long,
    /// because the precision of the sum covers it.
    private static Expression scaleConstant(Expression operand, int scale)
    {
        if (operand instanceof Constant constant && constant.value() != null && constant.type() instanceof DecimalType type) {
            return new Constant(createDecimalType(MAX_SHORT_PRECISION, scale), (long) constant.value() * longTenToNth(scale - type.getScale()));
        }
        return operand;
    }

    private static Optional<TileKernel> arithmeticKernel(CatalogSchemaFunctionName name, Type left, Type right, Type result)
    {
        if (left.equals(INTEGER) && right.equals(INTEGER) && result.equals(INTEGER)) {
            if (name.equals(builtinFunctionName(ADD))) {
                return Optional.of(new IntegerAddKernel());
            }
            if (name.equals(builtinFunctionName(SUBTRACT))) {
                return Optional.of(new IntegerSubtractKernel());
            }
        }
        if (left.equals(BIGINT) && right.equals(BIGINT) && result.equals(BIGINT)) {
            if (name.equals(builtinFunctionName(ADD))) {
                return Optional.of(new BigintAddKernel());
            }
            if (name.equals(builtinFunctionName(SUBTRACT))) {
                return Optional.of(new BigintSubtractKernel());
            }
        }
        if (left instanceof DecimalType leftDecimal && leftDecimal.isShort() &&
                right instanceof DecimalType rightDecimal && rightDecimal.isShort() &&
                result instanceof DecimalType resultDecimal) {
            return shortDecimalKernel(name, leftDecimal, rightDecimal, resultDecimal);
        }
        return Optional.empty();
    }

    private static Optional<TileKernel> shortDecimalKernel(CatalogSchemaFunctionName name, DecimalType left, DecimalType right, DecimalType result)
    {
        if (name.equals(builtinFunctionName(MULTIPLY))) {
            return Optional.of(result.isShort() ? new ShortDecimalMultiplyKernel() : new ShortDecimalMultiplyToLongKernel());
        }
        // The scale of a short sum is the larger scale of the operands, so only the operands are scaled
        if (result.isShort() && (name.equals(builtinFunctionName(ADD)) || name.equals(builtinFunctionName(SUBTRACT)))) {
            boolean add = name.equals(builtinFunctionName(ADD));
            long leftFactor = longTenToNth(result.getScale() - left.getScale());
            long rightFactor = longTenToNth(result.getScale() - right.getScale());
            if (leftFactor == 1 && rightFactor == 1) {
                return Optional.of(add ? new ShortDecimalAddKernel() : new ShortDecimalSubtractKernel());
            }
            return Optional.of(new ShortDecimalScaledAddKernel(leftFactor, add ? rightFactor : -rightFactor));
        }
        return Optional.empty();
    }

    /// Lists the types, because the bits of a type with the same storage may not compare like its values.
    private static Optional<TileKernel> comparisonKernel(CatalogSchemaFunctionName name, Type left, Type right)
    {
        if (!left.equals(right)) {
            return Optional.empty();
        }
        boolean isLong = left.equals(BIGINT) || (left instanceof DecimalType decimalType && decimalType.isShort());
        if (!isLong && !left.equals(INTEGER) && !left.equals(DATE)) {
            return Optional.empty();
        }
        if (name.equals(builtinFunctionName(EQUAL))) {
            return Optional.of(isLong ? new LongEqualKernel() : new IntEqualKernel());
        }
        if (name.equals(builtinFunctionName(LESS_THAN))) {
            return Optional.of(isLong ? new LongLessThanKernel() : new IntLessThanKernel());
        }
        if (name.equals(builtinFunctionName(LESS_THAN_OR_EQUAL))) {
            return Optional.of(isLong ? new LongLessThanOrEqualKernel() : new IntLessThanOrEqualKernel());
        }
        return Optional.empty();
    }

    private static Optional<TileKernel> castKernel(Type source, Type target)
    {
        if (source.equals(INTEGER) && target.equals(BIGINT)) {
            return Optional.of(new IntegerToBigintKernel());
        }
        if (source.equals(INTEGER) && target instanceof DecimalType decimalType && decimalType.isShort()) {
            return Optional.of(new IntegerToShortDecimalKernel(decimalType));
        }
        return Optional.empty();
    }

    private static Optional<TileKernel> coalesceKernel(Type type)
    {
        return storageOf(type).flatMap(storage -> switch (storage) {
            case INT, BOOLEAN -> Optional.of(new IntCoalesceKernel());
            case LONG -> Optional.of(new LongCoalesceKernel());
            case BYTE, SHORT, INT128 -> Optional.empty();
        });
    }

    private static Optional<TileSelectKernel> selectKernel(Type type)
    {
        return storageOf(type).flatMap(storage -> switch (storage) {
            case INT, BOOLEAN -> Optional.of(new IntSelectKernel());
            case LONG -> Optional.of(new LongSelectKernel());
            case BYTE, SHORT, INT128 -> Optional.empty();
        });
    }

    private int loadRegister(int channel, List<Integer> fields)
    {
        for (Load load : loads) {
            if (load.channel() == channel && load.fields().equals(fields)) {
                return load.register();
            }
        }
        int register = registerCount++;
        loads.add(new Load(channel, fields, register, false));
        return register;
    }

    private int constantRegister(TileStorage storage, Object storedValue, boolean isNull)
    {
        int register = registerCount++;
        constants.add(new TileProgram.Constant(register, storage, storage.allocateFilled(TILE_SIZE, storedValue), isNull ? new long[wordsForBits(TILE_SIZE)] : null));
        return register;
    }

    private int scratchRegister(TileStorage storage)
    {
        for (Scratch free : freeScratch) {
            if (free.storage() == storage) {
                freeScratch.remove(free);
                return free.register();
            }
        }
        int register = registerCount++;
        scratch.add(new Scratch(register, storage));
        return register;
    }

    /// Adds a step with one operand for an operation that needs several steps, and returns the register with its result.
    private int addIntermediateStep(TileKernel kernel, int operand, TileStorage resultStorage, int guard)
    {
        return addIntermediateStep(new KernelOperation(kernel, operand, operand, guard, guard), resultStorage);
    }

    private int addIntermediateStep(Operation operation, TileStorage resultStorage)
    {
        int output = scratchRegister(resultStorage);
        addStep(operation, output);
        return output;
    }

    private void addStep(Operation operation, int output)
    {
        if (needsZeroOffsets(operation)) {
            operation = withZeroOffsets(operation);
        }
        List<Integer> operands = switch (operation) {
            case KernelOperation(TileKernel kernel, int left, int right, int guard, int rightGuard) -> {
                steps.add(new KernelStep(kernel, left, right, output, guard, rightGuard));
                yield ImmutableList.of(left, right);
            }
            case SelectOperation(TileSelectKernel kernel, int condition, int left, int right, int guard, int leftGuard, int rightGuard) -> {
                steps.add(new SelectStep(kernel, condition, left, right, output, guard, leftGuard, rightGuard));
                yield ImmutableList.of(condition, left, right);
            }
        };
        // Only this step reads an intermediate result that is not retained, after the guard steps that test it, so its register
        // is free now. The output never shares a register with an operand, because the operands are only released after the
        // output has its register.
        for (Scratch register : scratch) {
            if (operands.contains(register.register()) && !retained.containsValue(register.register())) {
                freeScratch.add(register);
            }
        }
    }

    private Operation withZeroOffsets(Operation operation)
    {
        return switch (operation) {
            case KernelOperation(TileKernel kernel, int left, int right, int guard, int rightGuard) -> {
                int zeroOffsetLeft = zeroOffsetRegister(left);
                int zeroOffsetRight = left == right ? zeroOffsetLeft : zeroOffsetRegister(right);
                yield new KernelOperation(kernel, zeroOffsetLeft, zeroOffsetRight, guard, rightGuard);
            }
            // The condition is a boolean, which always has offset 0
            case SelectOperation(TileSelectKernel kernel, int condition, int left, int right, int guard, int leftGuard, int rightGuard) -> {
                int zeroOffsetLeft = zeroOffsetRegister(left);
                int zeroOffsetRight = left == right ? zeroOffsetLeft : zeroOffsetRegister(right);
                yield new SelectOperation(kernel, condition, zeroOffsetLeft, zeroOffsetRight, guard, leftGuard, rightGuard);
            }
        };
    }

    /// Returns a register with the same rows and offset 0. Constants and scratch registers already have that offset.
    private int zeroOffsetRegister(int register)
    {
        TileStorage blockStorage = blockRegisters.get(register);
        if (blockStorage != null) {
            // Another projection reads the result of this one
            return addIntermediateStep(copy(register), blockStorage);
        }
        loads.replaceAll(load -> load.register() == register ? load.withZeroOffset() : load);
        return register;
    }

    private static boolean needsZeroOffsets(Operation operation)
    {
        return switch (operation) {
            case KernelOperation kernelOperation -> kernelOperation.kernel().needsZeroOffsets();
            case SelectOperation _ -> true;
        };
    }

    private record GuardKey(int parent, int operand, GuardCondition condition) {}

    private record GuardedExpression(Expression expression, int guard) {}

    /// A step whose operands have registers, but whose output does not have one yet.
    private sealed interface Operation
            permits KernelOperation, SelectOperation {}

    private record KernelOperation(TileKernel kernel, int left, int right, int guard, int rightGuard)
            implements Operation {}

    private record SelectOperation(TileSelectKernel kernel, int condition, int left, int right, int guard, int leftGuard, int rightGuard)
            implements Operation {}
}
