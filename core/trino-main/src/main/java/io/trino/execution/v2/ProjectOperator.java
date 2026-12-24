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
package io.trino.execution.v2;

import io.trino.Session;
import io.trino.execution.v2.Batch.Column;
import io.trino.operator.project.ColumnarScalarFunctionPageProjection;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isColumnarProjectionEnabled;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static java.lang.Math.addExact;

public final class ProjectOperator
        implements Operator
{
    private static final int[] SINGLE_POSITION = {0};
    private static final int MAX_BATCH_SIZE = PageProcessor.MAX_BATCH_SIZE;
    private static final int INITIAL_VARIABLE_BATCH_SIZE = 8;
    // V2 charges emitted projection results and in-flight exchange pages against the per-node
    // cap, so target V2's 1 MB page size and cap slices at 4 MB rather than stock's 4-16 MB.
    private static final long MIN_BATCH_BYTES = DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    private static final long MAX_BATCH_BYTES = 4L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId id,
            PageFunctionCompiler compiler,
            PlannerContext plannerContext,
            Session session,
            List<? extends Expression> projections,
            Map<Symbol, Integer> layout)
    {
        String name = ProjectOperator.class.getSimpleName();
        if (projections.stream().allMatch(Reference.class::isInstance)) {
            int[] channels = projections.stream().mapToInt(reference -> layout.get(Symbol.from((Reference) reference))).toArray();
            boolean identity = Batch.isIdentity(channels);
            return new OperatorFactory(operatorId, id, name, _ -> (PassThroughOperator) (input, output) ->
                    input.positionCount() == 0 || output.emitFinal(identity && input.channelCount() == channels.length ? input : input.project(channels)));
        }

        CharVarcharCoercion coercion = getCharVarcharCoercion(session);
        boolean columnar = isColumnarProjectionEnabled(session);
        Map<Expression, Integer> channelsByExpression = new HashMap<>();
        // Number each new slot after the inputs. Only the computations have
        // to be bound per batch, even when the first output is computed.
        int inputWidth = layout.values().stream().mapToInt(Integer::intValue).max().orElse(-1) + 1;
        int[] channels = new int[projections.size()];
        List<Projection> bindings = new ArrayList<>();
        boolean variableWidth = false;
        long fixedWidthPerRow = 0;
        for (int i = 0; i < channels.length; i++) {
            Expression expression = projections.get(i);
            if (expression instanceof Reference reference) {
                channels[i] = layout.get(Symbol.from(reference));
                continue;
            }
            Integer previous = channelsByExpression.get(expression);
            if (previous != null) {
                channels[i] = previous;
                continue;
            }
            // A field of a ROW column, or a ROW of columns and constants, is a view of the
            // input's blocks and copies no data
            if (expression instanceof FieldReference fieldReference) {
                int bound = bindRowField(fieldReference, layout, channelsByExpression, inputWidth, bindings);
                if (bound >= 0) {
                    channels[i] = bound;
                    channelsByExpression.put(expression, bound);
                    continue;
                }
            }
            if (expression instanceof Row row) {
                int bound = bindRow(row, layout, channelsByExpression, inputWidth, bindings);
                if (bound >= 0) {
                    channels[i] = bound;
                    channelsByExpression.put(expression, bound);
                    continue;
                }
            }
            channels[i] = inputWidth + bindings.size();

            // Generated projections build independent result storage. Columnar
            // specializations can instead return views of borrowed arguments.
            Supplier<PageProjection> supplier = compiler.compileProjection(expression, layout, coercion, Optional.empty(), columnar && expression instanceof Call);
            PageProjection projection = supplier.get();
            Sharing sharing = sharing(projection, expression);
            // A generated projection keeps its last builder, so each load gets
            // its own. A columnar projection is stateless, so loads share it.
            Supplier<PageProjection> compiled = sharing == Sharing.NONE ? supplier : () -> projection;
            int width = expression.type() instanceof FixedWidthType type && !(expression instanceof Constant) ? type.getFixedSize() : 0;
            if (width > 0) {
                fixedWidthPerRow += width;
            }
            else if (!(expression instanceof Constant)) {
                variableWidth = true;
            }
            if (canDefer(plannerContext, coercion, expression)) {
                channelsByExpression.put(expression, channels[i]);
                bindings.add((operator, input) -> operator.deferred(compiled, width, sharing, input));
            }
            else {
                // A reader can invalidate the batch cache on narrowing. Capture
                // the independent result so volatile expressions never run twice.
                int slot = bindings.size();
                bindings.add((operator, input) -> operator.eager(slot, compiled, width, sharing, input));
            }
        }
        Projection[] computations = bindings.toArray(Projection[]::new);
        boolean appendOnly = channels.length == inputWidth + computations.length && Batch.isIdentity(channels);
        int[] mapping = appendOnly ? null : channels;
        int initialBatchSize;
        if (variableWidth) {
            initialBatchSize = INITIAL_VARIABLE_BATCH_SIZE;
        }
        else if (fixedWidthPerRow == 0) {
            initialBatchSize = Integer.MAX_VALUE;
        }
        else {
            initialBatchSize = (int) Math.clamp(MAX_BATCH_BYTES / fixedWidthPerRow, 1, MAX_BATCH_SIZE);
        }
        return new OperatorFactory(operatorId, id, name, context -> new ProjectOperator(context, inputWidth, mapping, computations, initialBatchSize));
    }

    private static int bindRowField(
            FieldReference fieldReference,
            Map<Symbol, Integer> layout,
            Map<Expression, Integer> channelsByExpression,
            int inputWidth,
            List<Projection> bindings)
    {
        List<Integer> fields = new ArrayList<>();
        Expression base = fieldReference;
        Integer sourceChannel = null;
        while (base instanceof FieldReference field) {
            fields.add(field.field());
            base = field.base();
            sourceChannel = channelsByExpression.get(base);
            if (sourceChannel != null) {
                break;
            }
        }
        if (sourceChannel == null) {
            if (!(base instanceof Reference reference)) {
                return -1;
            }
            sourceChannel = layout.get(Symbol.from(reference));
            if (sourceChannel == null) {
                return -1;
            }
        }
        Collections.reverse(fields);
        Column column = Batch.projectRowField(sourceChannel, fields.stream().mapToInt(Integer::intValue).toArray());
        int outputChannel = inputWidth + bindings.size();
        bindings.add((_, _) -> column);
        return outputChannel;
    }

    private static int bindRow(
            Row row,
            Map<Symbol, Integer> layout,
            Map<Expression, Integer> channelsByExpression,
            int inputWidth,
            List<Projection> bindings)
    {
        List<Expression> items = row.items();
        if (items.isEmpty()) {
            return -1;
        }
        for (Expression item : items) {
            if (item instanceof Reference reference) {
                if (!layout.containsKey(Symbol.from(reference))) {
                    return -1;
                }
            }
            else if (!(item instanceof Constant)) {
                return -1;
            }
        }
        int[] fieldChannels = new int[items.size()];
        for (int i = 0; i < items.size(); i++) {
            Expression item = items.get(i);
            if (item instanceof Reference reference) {
                fieldChannels[i] = layout.get(Symbol.from(reference));
            }
            else {
                Constant constant = (Constant) item;
                Integer existing = channelsByExpression.get(constant);
                if (existing != null) {
                    fieldChannels[i] = existing;
                }
                else {
                    Block value = constant.getValueAsBlock();
                    Column constantColumn = positions -> RunLengthEncodedBlock.create(value, positions.size());
                    int constantChannel = inputWidth + bindings.size();
                    channelsByExpression.put(constant, constantChannel);
                    bindings.add((_, _) -> constantColumn);
                    fieldChannels[i] = constantChannel;
                }
            }
        }
        Column rowColumn = Batch.projectRow(fieldChannels);
        int outputChannel = inputWidth + bindings.size();
        bindings.add((_, _) -> rowColumn);
        return outputChannel;
    }

    private static boolean canDefer(PlannerContext plannerContext, CharVarcharCoercion coercion, Expression expression)
    {
        // mayFail assumes casts to VARCHAR and division by nonzero constants
        // are safe, and skips lambda bodies. Keep those eager: e.g. JSON arrays
        // cannot be cast to VARCHAR and BIGINT minimum divided by -1 overflows.
        return isDeterministic(expression) &&
                preOrder(expression).noneMatch(node -> node instanceof Cast ||
                        node instanceof Lambda ||
                        (node instanceof Call call && call.function().name().equals(builtinFunctionName(DIVIDE)))) &&
                !mayFail(plannerContext, coercion, expression);
    }

    // Decide from what the compiler produced. Only a call runs columnar.
    private static Sharing sharing(PageProjection projection, Expression expression)
    {
        if (!(projection instanceof ColumnarScalarFunctionPageProjection)) {
            return Sharing.NONE;
        }
        BoundSignature signature = ((Call) expression).function().signature();
        if (isOwnedColumnar(signature)) {
            return Sharing.ARGUMENT;
        }
        // String and binary concat share one kernel. Array concat is another function.
        Type type = signature.getReturnType();
        if (signature.getName().equals(builtinFunctionName("concat")) && (type instanceof VarcharType || type instanceof VarbinaryType)) {
            return Sharing.RUN;
        }
        return Sharing.VIEW;
    }

    // Columnar functions that build independent result storage, or return
    // their argument as is when no value changes. Match only the overloads
    // with such a columnar form, so any other overload is never trusted.
    // TODO: Replace this list of builtin names, and the borrowed flag it feeds, once
    //  ColumnarScalarFunctionPageProjection reports what its result shares with its arguments.
    private static boolean isOwnedColumnar(BoundSignature signature)
    {
        if (!isBuiltinFunctionName(signature.getName())) {
            return false;
        }
        List<Type> arguments = signature.getArgumentTypes();
        return switch (signature.getName().functionName()) {
            case "cardinality" -> arguments.getFirst() instanceof ArrayType || arguments.getFirst() instanceof MapType;
            case "lower", "replace", "split_part", "substring", "upper" -> arguments.getFirst() instanceof VarcharType;
            // Only the forms that trim whitespace have a columnar overload
            case "ltrim", "rtrim", "trim" -> arguments.size() == 1 && arguments.getFirst() instanceof VarcharType;
            default -> false;
        };
    }

    // What a result can share with the batch it was computed from
    private enum Sharing
    {
        // Nothing, as generated projections build independent storage
        NONE,
        // At most an entire argument, returned as is. Over the full range
        // that compute passes, a listed function never returns a view of one.
        ARGUMENT,
        // Independent storage, or a run that repeats the value of an
        // argument's run, which compute copies
        RUN,
        // Views of argument storage, which compute copies
        VIEW,
    }

    @FunctionalInterface
    private interface PassThroughOperator
            extends Operator
    {
        @Override
        default boolean isPassThrough()
        {
            return true;
        }
    }

    @FunctionalInterface
    private interface Projection
    {
        Column bind(ProjectOperator operator, Batch input);
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation results;
    private final ConnectorSession session;
    private final int inputWidth;
    @Nullable
    private final int[] channels;
    private final Projection[] projections;
    private final Block[] cached;
    private final PageProcessorMetrics metrics = new PageProcessorMetrics();
    // Deferred results loaded over a selection of the slice, by identity, charged until the batch releases them
    private final Map<Block, Long> charged = new IdentityHashMap<>();
    private int batchSize;
    private long sliceBytes;
    // Whether the last compute returned an argument as is, which stays
    // charged to its owner
    // TODO: Temporary, with isOwnedColumnar()
    private boolean borrowed;

    private ProjectOperator(ExecutionContext context, int inputWidth, @Nullable int[] channels, Projection[] projections, int initialBatchSize)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        results = memory.allocate("Projection results");
        session = context.session().toConnectorSession();
        this.inputWidth = inputWidth;
        this.channels = channels;
        this.projections = projections;
        this.cached = new Block[projections.length];
        this.batchSize = initialBatchSize;
    }

    @Override
    public boolean isPassThrough()
    {
        return true;
    }

    // Slices adapt to result size: a slice whose results pass MAX_BATCH_BYTES halves the batch size
    // and retries, and slices under MIN_BATCH_BYTES double it. Eager results survive a retry in
    // cached[], still charged, so the retry and later slices reuse them rather than evaluate again.
    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int total = input.positionCount();
        if (total == 0) {
            return true;
        }
        try {
            int offset = 0;
            int cachedRows = Integer.MAX_VALUE;
            while (offset < total) {
                int count = Math.min(Math.min(total - offset, batchSize), cachedRows);
                Batch slice = offset == 0 && count == total ? input : input.select(positionsRange(offset, count));
                sliceBytes = 0;
                // Evaluate every volatile or fallible expression in projection order
                // before a downstream selection or LIMIT can hide a live row.
                Column[] columns = new Column[projections.length];
                boolean overflow = false;
                for (int i = 0; i < columns.length; i++) {
                    columns[i] = projections[i].bind(this, slice);
                    if (count > 1 && sliceBytes > MAX_BATCH_BYTES) {
                        batchSize = Math.max(1, count / 2);
                        overflow = true;
                        break;
                    }
                }
                if (overflow) {
                    continue;
                }
                Batch projected = slice.project(inputWidth, channels, columns);
                boolean keepGoing = offset + count == total ? output.emitFinal(projected) : output.emit(projected);
                charged.clear();
                cachedRows = advanceCached(count);
                if (count > 1 && sliceBytes > MAX_BATCH_BYTES) {
                    batchSize = Math.max(1, count / 2);
                }
                else if (count == batchSize && sliceBytes < MIN_BATCH_BYTES && batchSize < MAX_BATCH_SIZE) {
                    batchSize = Math.min(MAX_BATCH_SIZE, batchSize * 2);
                }
                offset += count;
                if (!keepGoing) {
                    return false;
                }
            }
            return true;
        }
        finally {
            Arrays.fill(cached, null);
            charged.clear();
            results.release();
        }
    }

    private int advanceCached(int consumed)
    {
        long retained = 0;
        int cachedRows = Integer.MAX_VALUE;
        for (int i = 0; i < cached.length; i++) {
            Block block = cached[i];
            if (block != null) {
                int remaining = block.getPositionCount() - consumed;
                cached[i] = remaining > 0 ? block.getRegion(consumed, remaining) : null;
                if (remaining > 0) {
                    retained += cached[i].getRetainedSizeInBytes();
                    cachedRows = Math.min(cachedRows, remaining);
                }
            }
        }
        results.set(retained);
        return cachedRows;
    }

    private Column eager(int slot, Supplier<PageProjection> compiled, int width, Sharing sharing, Batch slice)
    {
        int count = slice.positionCount();
        Block result = cached[slot];
        if (result != null) {
            result = result.getPositionCount() == count ? result : result.getRegion(0, count);
        }
        else {
            result = compute(compiled, width, sharing, false, slice);
            cached[slot] = result;
        }
        sliceBytes += result.getSizeInBytes();
        return Column.fixed(result);
    }

    private Column deferred(Supplier<PageProjection> compiled, int width, Sharing sharing, Batch input)
    {
        return new Column()
        {
            @Nullable
            private Block full;

            @Override
            public Block load(SelectedPositions positions)
            {
                // A filter can read the full result before narrowing the reader.
                // Its independent storage is already charged through emit.
                if (full != null) {
                    return positions.select(full);
                }
                Block result = compute(compiled, width, sharing, true, input.select(positions));
                if (borrowed) {
                    // A borrowed argument stays charged to its owner. Never cache
                    // it here: the batch drops it when it narrows the reader.
                    return result;
                }
                sliceBytes += result.getSizeInBytes();
                if (!positions.isList() && positions.size() == input.positionCount()) {
                    full = result;
                }
                else {
                    charged.put(result, result.getRetainedSizeInBytes());
                }
                return result;
            }

            @Override
            public void release(Block block)
            {
                // This closure keeps the full result until process returns
                Long bytes = charged.remove(block);
                if (bytes != null) {
                    results.set(results.bytes() - bytes);
                }
            }
        };
    }

    // Charge exactly the storage a result adds. An argument returned as is
    // stays charged to its owner. A deferred load borrows it, since the batch
    // drops the load whenever it narrows the reader. A fixed column copies it,
    // and any other view is copied too.
    private Block compute(Supplier<PageProjection> compiled, int width, Sharing sharing, boolean borrow, Batch input)
    {
        context.checkpoint();
        long previous = results.bytes();
        if (width > 0) {
            results.reserve(previous + (long) width * input.positionCount());
        }
        // The generated projection keeps its last builder. Scope it to the load.
        PageProjection projection = compiled.get();
        SelectedPositions all = positionsRange(0, input.positionCount());
        Block result;
        boolean argument = false;
        // Time only the generated projection, as a stock page processor does,
        // and never a memory wait. A deferred result is timed when it loads.
        long start = System.nanoTime();
        if (sharing == Sharing.NONE) {
            // Like a stock page processor, read reader columns at the rows'
            // positions rather than through views, which each copy the
            // positions. The generated code still loads a column on first use.
            SelectedPositions positions = input.unselectedPositions(projection.getInputChannels().getInputChannels());
            if (positions == null) {
                result = projection.project(session, ExpressionInput.arguments(projection.getInputChannels(), input), all);
            }
            else {
                result = projection.project(session, ExpressionInput.Arguments.unselected(projection.getInputChannels(), input), positions);
            }
        }
        else {
            ExpressionInput.Arguments arguments = new ExpressionInput.Arguments(projection.getInputChannels(), input);
            result = projection.project(session, arguments, all);
            argument = arguments.isArgument(result);
        }
        metrics.recordProjectionTime(System.nanoTime() - start);
        // Set the final charge before waiting
        borrowed = argument && borrow;
        if (borrowed) {
            results.set(previous);
        }
        else {
            if (argument || sharing == Sharing.VIEW || (sharing == Sharing.RUN && result instanceof RunLengthEncodedBlock)) {
                result = detach(result, previous);
            }
            results.set(previous + result.getRetainedSizeInBytes());
        }
        context.waitForMemory();
        return result;
    }

    // Copy into storage the result owns, which neither aliases the input nor
    // counts the input's storage again. As in Batch.copyPage, reserve before
    // copying, and compact a dictionary of strings without expanding it. The
    // function already built the view, so its own size is not bounded here.
    private Block detach(Block block, long live)
    {
        int count = block.getPositionCount();
        SelectedPositions all = positionsRange(0, count);
        // As in Batch.retainFinal, replace the estimate in one step before
        // each wait, never below the charge the copy started from
        long floor = results.bytes();
        LongConsumer reserve = bytes -> results.setAndWait(Math.max(floor, addExact(live, bytes)));
        if (BatchCopy.isVariableWidthDictionary(block, count)) {
            return BatchCopy.copyDictionary((DictionaryBlock) block, all, 0, reserve);
        }
        long payload = BatchCopy.payloadBytes(block, all, false);
        if (block instanceof RunLengthEncodedBlock run) {
            reserve.accept(payload);
            return RunLengthEncodedBlock.create(BatchCopy.copy(run.getValue(), SINGLE_POSITION, 0, 1), count);
        }
        reserve.accept(addExact(payload, sizeOfIntArray(count)));
        int[] positions = new int[count];
        for (int position = 0; position < count; position++) {
            positions[position] = position;
        }
        return BatchCopy.copy(block, positions, 0, count);
    }

    @Override
    public void close()
    {
        memory.close();
        context.setLatestMetrics(metrics.getMetrics());
    }
}
