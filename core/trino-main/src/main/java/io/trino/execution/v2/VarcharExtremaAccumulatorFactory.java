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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.array.ObjectBigArray;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.UpdateMemory;
import io.trino.operator.aggregation.Accumulator;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.aggregation.AggregationMask;
import io.trino.operator.aggregation.AggregationMaskBuilder;
import io.trino.operator.aggregation.AggregationMaskCompiler;
import io.trino.operator.aggregation.GroupedAccumulator;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.lang.reflect.Constructor;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;

/**
 * Grouped {@code min}, {@code max} and {@code any_value} accumulators for {@link VarcharType}
 * on the V2 batch path. Unlike stock {@code InOut} state, which keeps a slice view into the
 * input block, each retained value is copied out of the borrowed batch buffer and charged to
 * the accumulator's estimated memory size.
 * <p>
 * Intermediate and final encodings match stock {@code InOutStateSerializer}: a single
 * {@link VarcharType} value with the exact same bound, or SQL {@code NULL} for an all-null
 * group.
 */
final class VarcharExtremaAccumulatorFactory
        implements AccumulatorFactory
{
    private static final CatalogSchemaFunctionName MIN_NAME = builtinFunctionName("min");
    private static final CatalogSchemaFunctionName MAX_NAME = builtinFunctionName("max");
    private static final CatalogSchemaFunctionName ANY_VALUE_NAME = builtinFunctionName("any_value");

    private static final Constructor<? extends AggregationMaskBuilder> MASK_BUILDER_CONSTRUCTOR =
            AggregationMaskCompiler.generateAggregationMaskBuilder(0);

    private static final VarcharExtremaAccumulatorFactory UNBOUNDED_MIN = new VarcharExtremaAccumulatorFactory(Operation.MIN, VARCHAR);
    private static final VarcharExtremaAccumulatorFactory UNBOUNDED_MAX = new VarcharExtremaAccumulatorFactory(Operation.MAX, VARCHAR);
    private static final VarcharExtremaAccumulatorFactory UNBOUNDED_ANY_VALUE = new VarcharExtremaAccumulatorFactory(Operation.ANY_VALUE, VARCHAR);

    enum Operation
    {
        MIN,
        MAX,
        ANY_VALUE,
    }

    private final Operation operation;
    private final VarcharType type;

    VarcharExtremaAccumulatorFactory(Operation operation, VarcharType type)
    {
        this.operation = requireNonNull(operation, "operation is null");
        this.type = requireNonNull(type, "type is null");
    }

    static Optional<AccumulatorFactory> forFunction(ResolvedFunction function)
    {
        if (function.functionKind() != FunctionKind.AGGREGATE) {
            return Optional.empty();
        }
        BoundSignature signature = function.signature();
        List<Type> arguments = signature.getArgumentTypes();
        if (arguments.size() != 1 || !(arguments.getFirst() instanceof VarcharType type) || !signature.getReturnType().equals(type)) {
            return Optional.empty();
        }
        CatalogSchemaFunctionName name = function.name();
        if (name.equals(MIN_NAME)) {
            return Optional.of(type.equals(VARCHAR) ? UNBOUNDED_MIN : new VarcharExtremaAccumulatorFactory(Operation.MIN, type));
        }
        if (name.equals(MAX_NAME)) {
            return Optional.of(type.equals(VARCHAR) ? UNBOUNDED_MAX : new VarcharExtremaAccumulatorFactory(Operation.MAX, type));
        }
        if (name.equals(ANY_VALUE_NAME)) {
            return Optional.of(type.equals(VARCHAR) ? UNBOUNDED_ANY_VALUE : new VarcharExtremaAccumulatorFactory(Operation.ANY_VALUE, type));
        }
        return Optional.empty();
    }

    @Override
    public List<Class<?>> getLambdaInterfaces()
    {
        return ImmutableList.of();
    }

    @Override
    public Accumulator createAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        throw new UnsupportedOperationException("VarcharExtremaAccumulatorFactory is grouped-only");
    }

    @Override
    public Accumulator createIntermediateAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        throw new UnsupportedOperationException("VarcharExtremaAccumulatorFactory is grouped-only");
    }

    @Override
    public GroupedAccumulator createGroupedAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        return new GroupedVarcharExtrema(operation, type);
    }

    @Override
    public GroupedAccumulator createGroupedIntermediateAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        return new GroupedVarcharExtrema(operation, type);
    }

    @Override
    public AggregationMaskBuilder createAggregationMaskBuilder()
    {
        try {
            return MASK_BUILDER_CONSTRUCTOR.newInstance();
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static final class GroupedVarcharExtrema
            implements GroupedAccumulator
    {
        private static final int INSTANCE_SIZE = instanceSize(GroupedVarcharExtrema.class);

        private final Operation operation;
        private final VarcharType type;
        private final ObjectBigArray<Slice> values = new ObjectBigArray<>();
        private long retainedSliceBytes;

        private GroupedVarcharExtrema(Operation operation, VarcharType type)
        {
            this.operation = operation;
            this.type = type;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + values.sizeOf() + retainedSliceBytes;
        }

        @Override
        public void compactIfNecessary(LocalMemoryContext memoryContext)
        {
            // Each winning value is copied out of its input page, so no state keeps a page alive.
        }

        @Override
        public void setGroupCount(int groupCount)
        {
            values.ensureCapacity(groupCount);
        }

        @Override
        public void addInput(int[] groupIds, Page page, AggregationMask mask)
        {
            if (mask.isSelectNone()) {
                return;
            }
            Block block = page.getBlock(0);
            VariableWidthBlock rawBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
            Slice rawSlice = rawBlock.getRawSlice();
            if (block instanceof RunLengthEncodedBlock) {
                int offset = rawBlock.getRawSliceOffset(0);
                int length = rawBlock.getSliceLength(0);
                if (mask.isSelectAll()) {
                    int positionCount = page.getPositionCount();
                    for (int position = 0; position < positionCount; position++) {
                        update(groupIds[position], rawSlice, offset, length);
                    }
                }
                else {
                    int count = mask.getSelectedPositionCount();
                    int[] selected = mask.getSelectedPositions();
                    for (int i = 0; i < count; i++) {
                        update(groupIds[selected[i]], rawSlice, offset, length);
                    }
                }
                return;
            }
            if (mask.isSelectAll()) {
                int positionCount = page.getPositionCount();
                for (int position = 0; position < positionCount; position++) {
                    int valuePosition = block.getUnderlyingValuePosition(position);
                    update(groupIds[position],
                            rawSlice,
                            rawBlock.getRawSliceOffset(valuePosition),
                            rawBlock.getSliceLength(valuePosition));
                }
            }
            else {
                int count = mask.getSelectedPositionCount();
                int[] selected = mask.getSelectedPositions();
                for (int i = 0; i < count; i++) {
                    int position = selected[i];
                    int valuePosition = block.getUnderlyingValuePosition(position);
                    update(groupIds[position],
                            rawSlice,
                            rawBlock.getRawSliceOffset(valuePosition),
                            rawBlock.getSliceLength(valuePosition));
                }
            }
        }

        @Override
        public void addIntermediate(int[] groupIds, Block block)
        {
            int positionCount = block.getPositionCount();
            if (positionCount == 0) {
                return;
            }
            VariableWidthBlock rawBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
            if (block instanceof RunLengthEncodedBlock) {
                if (rawBlock.isNull(0)) {
                    return;
                }
                Slice rawSlice = rawBlock.getRawSlice();
                int offset = rawBlock.getRawSliceOffset(0);
                int length = rawBlock.getSliceLength(0);
                for (int position = 0; position < positionCount; position++) {
                    update(groupIds[position], rawSlice, offset, length);
                }
                return;
            }
            Slice rawSlice = rawBlock.getRawSlice();
            boolean mayHaveNull = block.mayHaveNull();
            for (int position = 0; position < positionCount; position++) {
                int valuePosition = block.getUnderlyingValuePosition(position);
                if (mayHaveNull && rawBlock.isNull(valuePosition)) {
                    continue;
                }
                update(groupIds[position],
                        rawSlice,
                        rawBlock.getRawSliceOffset(valuePosition),
                        rawBlock.getSliceLength(valuePosition));
            }
        }

        private void update(int groupId, Slice rawSlice, int offset, int length)
        {
            Slice current = values.get(groupId);
            if (current != null) {
                switch (operation) {
                    case ANY_VALUE -> {
                        return;
                    }
                    case MIN -> {
                        if (rawSlice.compareTo(offset, length, current, 0, current.length()) >= 0) {
                            return;
                        }
                    }
                    case MAX -> {
                        if (rawSlice.compareTo(offset, length, current, 0, current.length()) <= 0) {
                            return;
                        }
                    }
                }
            }

            Slice copy;
            if (length == 0) {
                copy = EMPTY_SLICE;
            }
            else {
                copy = Slices.allocate(length);
                copy.setBytes(0, rawSlice, offset, length);
            }
            if (current != null && current.length() > 0) {
                retainedSliceBytes -= current.getRetainedSize();
            }
            if (copy.length() > 0) {
                retainedSliceBytes += copy.getRetainedSize();
            }
            values.set(groupId, copy);
        }

        @Override
        public void evaluateIntermediate(int groupId, BlockBuilder output)
        {
            write(groupId, output);
        }

        @Override
        public void evaluateFinal(int groupId, BlockBuilder output)
        {
            write(groupId, output);
        }

        private void write(int groupId, BlockBuilder output)
        {
            Slice value = values.get(groupId);
            if (value == null) {
                output.appendNull();
            }
            else {
                type.writeSlice(output, value);
            }
        }

        @Override
        public void prepareFinal(UpdateMemory updateMemory) {}
    }
}
