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

import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.gen.tile.TileProgram.Part;
import io.trino.sql.gen.tile.TileProgram.Scratch;
import io.trino.sql.gen.tile.TileProgram.Step;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.gen.tile.TileProgram.TILE_SIZE;
import static io.trino.sql.gen.tile.TileStorage.storageOf;
import static java.util.Objects.requireNonNull;

/// Translates an expression to a [TileProgram], if there is a kernel for every operation in it, or for every operation outside
/// one [Part].
public final class TileProgramCompiler
{
    /// Every attempt with another part compiles the whole expression again, and generated SQL can nest thousands of operations.
    private static final int MAX_PART_CANDIDATES = 10;

    private final Map<Symbol, Integer> layout;
    private final List<Load> loads = new ArrayList<>();
    private final List<TileProgram.Constant> constants = new ArrayList<>();
    private final List<Scratch> scratch = new ArrayList<>();
    private final List<Scratch> freeScratch = new ArrayList<>();
    private final List<Step> steps = new ArrayList<>();
    private final Optional<Part> part;
    private int registerCount;

    private TileProgramCompiler(Map<Symbol, Integer> layout, Optional<Expression> part)
    {
        this.layout = requireNonNull(layout, "layout is null");
        this.part = part.map(expression -> new Part(expression, registerCount++));
    }

    /// Returns a program without a part if there is one, and otherwise the program with the smallest part among the candidates.
    public static Optional<TileProgram> compileTileProgram(Expression expression, Map<Symbol, Integer> layout)
    {
        Optional<TileProgram> program = new TileProgramCompiler(layout, Optional.empty()).compile(expression);
        if (program.isPresent()) {
            return program;
        }
        for (Expression part : partCandidates(expression)) {
            program = new TileProgramCompiler(layout, Optional.of(part)).compile(expression);
            if (program.isPresent()) {
                return program;
            }
        }
        return Optional.empty();
    }

    /// Returns operations below the root that row-wise code evaluates for every row, the innermost first. No other operation
    /// can be the part, because row-wise code stops at the first null argument, and only a constant is known not to be null.
    private static List<Expression> partCandidates(Expression root)
    {
        List<Expression> candidates = new ArrayList<>();
        Optional<Expression> operand = firstEvaluatedOperand(root);
        while (operand.isPresent()) {
            Expression expression = operand.orElseThrow();
            if (!(expression instanceof Reference) && !(expression instanceof Constant) && storageOf(expression.type()).isPresent()) {
                candidates.add(expression);
            }
            operand = firstEvaluatedOperand(expression);
        }
        return candidates.reversed().stream()
                .limit(MAX_PART_CANDIDATES)
                .filter(DeterminismEvaluator::isDeterministic)
                .collect(toImmutableList());
    }

    private static Optional<Expression> firstEvaluatedOperand(Expression expression)
    {
        return switch (expression) {
            case Call call -> call.arguments().stream()
                    .filter(argument -> !isNonNullConstant(argument))
                    .findFirst();
            case Cast cast -> Optional.of(cast.expression());
            default -> Optional.empty();
        };
    }

    private static boolean isNonNullConstant(Expression expression)
    {
        return switch (expression) {
            case Constant constant -> constant.value() != null;
            case Cast cast when cast.kind() == Cast.Kind.REINTERPRET -> isNonNullConstant(cast.expression());
            default -> false;
        };
    }

    private Optional<TileProgram> compile(Expression expression)
    {
        Optional<TileStorage> outputStorage = storageOf(expression.type());
        if (outputStorage.isEmpty()) {
            return Optional.empty();
        }
        Optional<Operation> operation = compileOperation(expression);
        if (operation.isEmpty() || (loads.isEmpty() && part.isEmpty())) {
            return Optional.empty();
        }
        addStep(operation.orElseThrow(), registerCount++);
        return Optional.of(new TileProgram(registerCount, part, loads, constants, scratch, steps, outputStorage.orElseThrow()));
    }

    /// Returns the register with the value of the expression.
    private OptionalInt compileOperand(Expression expression)
    {
        if (part.isPresent() && part.orElseThrow().expression().equals(expression)) {
            return OptionalInt.of(part.orElseThrow().register());
        }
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
            constants.add(new TileProgram.Constant(register, storage.orElseThrow().allocateFilled(TILE_SIZE, (long) constant.value())));
            return OptionalInt.of(register);
        }
        if (expression instanceof Cast cast && cast.kind() == Cast.Kind.REINTERPRET) {
            if (!storageOf(cast.expression().type()).equals(storage)) {
                return OptionalInt.empty();
            }
            return compileOperand(cast.expression());
        }

        Optional<Operation> operation = compileOperation(expression);
        if (operation.isEmpty()) {
            return OptionalInt.empty();
        }
        int output = scratchRegister(storage.orElseThrow());
        addStep(operation.orElseThrow(), output);
        return OptionalInt.of(output);
    }

    private Optional<Operation> compileOperation(Expression expression)
    {
        return switch (expression) {
            case Call call when call.arguments().size() == 2 -> compileCall(call);
            case Cast cast when cast.kind() == Cast.Kind.CONVERT -> compileCast(cast);
            default -> Optional.empty();
        };
    }

    private Optional<Operation> compileCall(Call call)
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
        OptionalInt leftRegister = compileOperand(left);
        if (leftRegister.isEmpty()) {
            return Optional.empty();
        }
        OptionalInt rightRegister = compileOperand(right);
        if (rightRegister.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new Operation(kernel.orElseThrow(), leftRegister.orElseThrow(), rightRegister.orElseThrow()));
    }

    private Optional<Operation> compileCast(Cast cast)
    {
        Optional<TileKernel> kernel = castKernel(cast.expression().type(), cast.type());
        if (kernel.isEmpty()) {
            return Optional.empty();
        }
        OptionalInt operand = compileOperand(cast.expression());
        if (operand.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new Operation(kernel.orElseThrow(), operand.orElseThrow(), operand.orElseThrow()));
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

    private int loadRegister(int channel)
    {
        for (Load load : loads) {
            if (load.channel() == channel) {
                return load.register();
            }
        }
        int register = registerCount++;
        loads.add(new Load(channel, register));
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
        steps.add(new Step(operation.kernel(), operation.left(), operation.right(), output));
        // An intermediate result has one reader, so its register is free now. The output never shares a register with an
        // operand, because the operands are only released after the output has its register.
        for (Scratch register : scratch) {
            if (register.register() == operation.left() || register.register() == operation.right()) {
                freeScratch.add(register);
            }
        }
    }

    private record Operation(TileKernel kernel, int left, int right) {}
}
