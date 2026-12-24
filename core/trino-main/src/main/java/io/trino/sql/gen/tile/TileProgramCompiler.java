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

import io.trino.operator.project.InputChannels;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.tile.TileKernel.NullRule;
import io.trino.sql.gen.tile.TileProgram.GuardCondition;
import io.trino.sql.gen.tile.TileProgram.GuardStep;
import io.trino.sql.gen.tile.TileProgram.KernelStep;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.gen.tile.TileProgram.Scratch;
import io.trino.sql.gen.tile.TileProgram.Step;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.gen.tile.TileProgram.ALL_ROWS;
import static io.trino.sql.gen.tile.TileProgram.GuardCondition.IS_NOT_NULL;
import static io.trino.sql.gen.tile.TileProgram.GuardCondition.IS_NULL;
import static io.trino.sql.gen.tile.TileProgram.TILE_SIZE;
import static io.trino.sql.gen.tile.TileStorage.storageOf;
import static java.util.Objects.requireNonNull;

/// Translates an expression to a [TileProgram], if there is a kernel for every operation in it.
public final class TileProgramCompiler
{
    private final Map<Symbol, Integer> layout;
    private final List<Load> loads = new ArrayList<>();
    private final List<TileProgram.Constant> constants = new ArrayList<>();
    private final List<Scratch> scratch = new ArrayList<>();
    private final List<Scratch> freeScratch = new ArrayList<>();
    private final List<Step> steps = new ArrayList<>();
    /// The channels that the row-wise code reads for every row. It loads the others when a row needs them.
    private final Set<Integer> eagerChannels;
    private int registerCount;
    private int guardCount = ALL_ROWS + 1;

    private TileProgramCompiler(Expression expression, Map<Symbol, Integer> layout)
    {
        this.layout = requireNonNull(layout, "layout is null");
        InputChannels inputChannels = rewritePageFieldsToInputParameters(expression, layout).inputChannels();
        eagerChannels = IntStream.range(0, inputChannels.size())
                .filter(inputChannels::isEagerlyLoaded)
                .mapToObj(inputChannels.getInputChannels()::get)
                .collect(toImmutableSet());
    }

    /// Returns empty if any part of the expression is not supported, because a program evaluates the whole expression.
    public static Optional<TileProgram> compileTileProgram(Expression expression, Map<Symbol, Integer> layout)
    {
        return new TileProgramCompiler(expression, layout).compile(expression);
    }

    private Optional<TileProgram> compile(Expression expression)
    {
        Optional<TileStorage> outputStorage = storageOf(expression.type());
        if (outputStorage.isEmpty()) {
            return Optional.empty();
        }
        Optional<Operation> operation = compileOperation(expression, ALL_ROWS);
        if (operation.isEmpty() || loads.isEmpty()) {
            return Optional.empty();
        }
        Operation result = operation.orElseThrow();
        if (result.kernel().needsZeroOffsets()) {
            checkState(outputStorage.orElseThrow() != TileStorage.INT128, "A copied result cannot be stored as INT128");
            // The rows of a tile do not start at offset 0 of the output block
            int register = scratchRegister(outputStorage.orElseThrow());
            addStep(result, register);
            result = new Operation(new CopyKernel(), register, register, ALL_ROWS, ALL_ROWS);
        }
        int output = registerCount++;
        addStep(result, output);
        return Optional.of(new TileProgram(registerCount, guardCount, loads, constants, scratch, steps, output, outputStorage.orElseThrow()));
    }

    /// Returns the register with the value of the expression for the rows of the guard.
    private OptionalInt compileOperand(Expression expression, int guard)
    {
        Optional<TileStorage> storage = storageOf(expression.type());
        if (storage.isEmpty()) {
            return OptionalInt.empty();
        }
        if (expression instanceof Reference reference) {
            Integer channel = layout.get(Symbol.from(reference));
            if (channel == null) {
                return OptionalInt.empty();
            }
            return OptionalInt.of(loadRegister(channel));
        }
        if (expression instanceof Constant constant) {
            if (constant.value() == null) {
                return OptionalInt.empty();
            }
            int register = registerCount++;
            constants.add(new TileProgram.Constant(register, storage.orElseThrow(), storage.orElseThrow().allocateFilled(TILE_SIZE, (long) constant.value())));
            return OptionalInt.of(register);
        }
        if (expression instanceof Cast cast && cast.kind() == Cast.Kind.REINTERPRET) {
            if (!storageOf(cast.expression().type()).equals(storage)) {
                return OptionalInt.empty();
            }
            return compileOperand(cast.expression(), guard);
        }

        Optional<Operation> operation = compileOperation(expression, guard);
        if (operation.isEmpty()) {
            return OptionalInt.empty();
        }
        int output = scratchRegister(storage.orElseThrow());
        addStep(operation.orElseThrow(), output);
        return OptionalInt.of(output);
    }

    private Optional<Operation> compileOperation(Expression expression, int guard)
    {
        return switch (expression) {
            case Call call when call.arguments().size() == 2 -> compileCall(call, guard);
            case Cast cast when cast.kind() == Cast.Kind.CONVERT -> compileCast(cast, guard);
            case Coalesce coalesce -> compileCoalesce(coalesce, guard);
            default -> Optional.empty();
        };
    }

    private Optional<Operation> compileCall(Call call, int guard)
    {
        CatalogSchemaFunctionName name = call.function().name();
        Expression left = call.arguments().getFirst();
        Expression right = call.arguments().getLast();
        if ((name.equals(builtinFunctionName(ADD)) || name.equals(builtinFunctionName(SUBTRACT))) &&
                call.type() instanceof DecimalType resultType && resultType.isShort() &&
                left.type() instanceof DecimalType leftType && leftType.isShort() &&
                right.type() instanceof DecimalType rightType && rightType.isShort()) {
            left = scaleConstant(left, resultType.getScale());
            right = scaleConstant(right, resultType.getScale());
        }

        Optional<TileKernel> kernel = arithmeticKernel(name, left.type(), right.type(), call.type());
        if (kernel.isEmpty()) {
            return Optional.empty();
        }
        return compileOperation(kernel.orElseThrow(), left, right, guard);
    }

    /// Three operands are evaluated as `COALESCE(COALESCE(a, b), c)`, and so on.
    private Optional<Operation> compileCoalesce(Coalesce coalesce, int guard)
    {
        Optional<TileKernel> kernel = coalesceKernel(coalesce.type());
        if (kernel.isEmpty()) {
            return Optional.empty();
        }
        List<Expression> operands = coalesce.operands();
        Expression left = operands.getFirst();
        if (operands.size() > 2) {
            left = new Coalesce(operands.subList(0, operands.size() - 1));
        }
        return compileOperation(kernel.orElseThrow(), left, operands.getLast(), guard);
    }

    private Optional<Operation> compileOperation(TileKernel kernel, Expression left, Expression right, int guard)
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
        return Optional.of(new Operation(kernel, leftRegister.orElseThrow(), rightRegister.orElseThrow(), guard, rightGuard));
    }

    /// Returns the guard for the right operand, which the row-wise code only evaluates if the left one does not decide the result.
    private int guardRightOperand(NullRule nullRule, int left, Expression right, int guard)
    {
        return switch (nullRule) {
            // Few rows skip an argument of a call, so it is evaluated for all of them if that does not load a column. A failure
            // in a row that skips it makes the generated projection evaluate the page.
            case ANY_NULL -> readsLazyColumn(right) ? addGuard(guard, left, IS_NOT_NULL) : guard;
            case BOTH_NULL -> isAvailable(right) ? guard : addGuard(guard, left, IS_NULL);
        };
    }

    private int addGuard(int parent, int operand, GuardCondition condition)
    {
        int guard = guardCount++;
        steps.add(new GuardStep(parent, operand, condition, guard));
        return guard;
    }

    /// Returns true if reading the operand takes no step and does not load a column early.
    private boolean isAvailable(Expression operand)
    {
        return switch (operand) {
            case Constant _ -> true;
            case Reference _ -> !readsLazyColumn(operand);
            case Cast cast when cast.kind() == Cast.Kind.REINTERPRET -> isAvailable(cast.expression());
            default -> false;
        };
    }

    private boolean readsLazyColumn(Expression expression)
    {
        if (expression instanceof Reference reference) {
            return !eagerChannels.contains(layout.get(Symbol.from(reference)));
        }
        return expression.children().stream().anyMatch(this::readsLazyColumn);
    }

    private Optional<Operation> compileCast(Cast cast, int guard)
    {
        Optional<TileKernel> kernel = castKernel(cast.expression().type(), cast.type());
        if (kernel.isEmpty()) {
            return Optional.empty();
        }
        OptionalInt operand = compileOperand(cast.expression(), guard);
        if (operand.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new Operation(kernel.orElseThrow(), operand.orElseThrow(), operand.orElseThrow(), guard, guard));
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
            case INT -> Optional.of(new IntCoalesceKernel());
            case LONG -> Optional.of(new LongCoalesceKernel());
            case INT128 -> Optional.empty();
        });
    }

    private int loadRegister(int channel)
    {
        for (Load load : loads) {
            if (load.channel() == channel) {
                return load.register();
            }
        }
        int register = registerCount++;
        loads.add(new Load(channel, register, false));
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

    private void addStep(Operation operation, int output)
    {
        steps.add(new KernelStep(operation.kernel(), operation.left(), operation.right(), output, operation.guard(), operation.rightGuard()));
        if (operation.kernel().needsZeroOffsets()) {
            // Constants and intermediate results already have offset 0
            loads.replaceAll(load -> {
                if (load.register() == operation.left() || load.register() == operation.right()) {
                    return load.withZeroOffset();
                }
                return load;
            });
        }
        // Only this step reads an intermediate result, after the guard steps that test it, so its register is free now. The
        // output never shares a register with an operand, because the operands are only released after the output has its
        // register.
        for (Scratch register : scratch) {
            if (register.register() == operation.left() || register.register() == operation.right()) {
                freeScratch.add(register);
            }
        }
    }

    private record Operation(TileKernel kernel, int left, int right, int guard, int rightGuard) {}
}
