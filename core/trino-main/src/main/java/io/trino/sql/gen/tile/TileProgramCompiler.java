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
import io.trino.spi.type.Type;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.gen.tile.TileProgram.Scratch;
import io.trino.sql.gen.tile.TileProgram.Step;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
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
    private int registerCount;

    private TileProgramCompiler(Map<Symbol, Integer> layout)
    {
        this.layout = requireNonNull(layout, "layout is null");
    }

    /// Returns empty if any part of the expression is not supported, because a program evaluates the whole expression.
    public static Optional<TileProgram> compileTileProgram(Expression expression, Map<Symbol, Integer> layout)
    {
        return new TileProgramCompiler(layout).compile(expression);
    }

    private Optional<TileProgram> compile(Expression expression)
    {
        Optional<TileStorage> outputStorage = storageOf(expression.type());
        if (outputStorage.isEmpty()) {
            return Optional.empty();
        }
        Optional<Operation> operation = compileOperation(expression);
        if (operation.isEmpty() || loads.isEmpty()) {
            return Optional.empty();
        }
        Operation result = operation.orElseThrow();
        if (result.kernel().needsZeroOffsets()) {
            // The rows of a tile do not start at offset 0 of the output block
            int register = scratchRegister(outputStorage.orElseThrow());
            addStep(result, register);
            result = new Operation(new CopyKernel(), register, register);
        }
        addStep(result, registerCount++);
        return Optional.of(new TileProgram(registerCount, loads, constants, scratch, steps, outputStorage.orElseThrow()));
    }

    /// Returns the register with the value of the expression.
    private OptionalInt compileOperand(Expression expression)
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
        Optional<TileKernel> kernel = switch (expression) {
            case Call call when call.arguments().size() == 2 -> arithmeticKernel(
                    call.function().name(),
                    call.arguments().getFirst().type(),
                    call.arguments().getLast().type(),
                    call.type());
            case Cast cast when cast.kind() == Cast.Kind.CONVERT -> castKernel(cast.expression().type(), cast.type());
            default -> Optional.empty();
        };
        if (kernel.isEmpty()) {
            return Optional.empty();
        }

        OptionalInt left = compileOperand(expression.children().getFirst());
        if (left.isEmpty()) {
            return Optional.empty();
        }
        OptionalInt right = left;
        if (expression instanceof Call) {
            right = compileOperand(expression.children().getLast());
            if (right.isEmpty()) {
                return Optional.empty();
            }
        }
        return Optional.of(new Operation(kernel.orElseThrow(), left.orElseThrow(), right.orElseThrow()));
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
        return Optional.empty();
    }

    private static Optional<TileKernel> castKernel(Type source, Type target)
    {
        if (source.equals(INTEGER) && target.equals(BIGINT)) {
            return Optional.of(new IntegerToBigintKernel());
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
        steps.add(new Step(operation.kernel(), operation.left(), operation.right(), output));
        if (operation.kernel().needsZeroOffsets()) {
            // Constants and intermediate results already have offset 0
            loads.replaceAll(load -> {
                if (load.register() == operation.left() || load.register() == operation.right()) {
                    return load.withZeroOffset();
                }
                return load;
            });
        }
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
