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
import com.google.common.primitives.Ints;
import io.trino.operator.OutputSpoolingOperatorFactory.OutputSpooler;
import io.trino.server.protocol.OutputColumn;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.spi.Page;
import io.trino.spi.spool.SpoolingManager;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static java.util.Objects.requireNonNull;

/// Encodes the query's rows for a client that reads spooled segments, at the root of the
/// output stage. The stock operator decides whether to inline, buffer or spool each page and
/// writes each segment on this driver's thread. This operator hands it stable pages of the
/// output columns and emits the rows describing the segments, which the task output sends in
/// place of the query's rows.
public final class OutputSpoolingOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            QueryDataEncoder.Factory encoderFactory,
            List<String> columnNames,
            List<Type> types,
            List<Integer> channels,
            SpoolingManager spoolingManager)
    {
        requireNonNull(encoderFactory, "encoderFactory is null");
        requireNonNull(spoolingManager, "spoolingManager is null");
        checkArgument(columnNames.size() == types.size() && types.size() == channels.size(), "Expected one name, type and channel per column");
        // The encoder reads the output columns in order from the pages handed to the stock operator
        ImmutableList.Builder<OutputColumn> columns = ImmutableList.builderWithExpectedSize(channels.size());
        for (int i = 0; i < channels.size(); i++) {
            columns.add(new OutputColumn(i, columnNames.get(i), types.get(i)));
        }
        List<OutputColumn> layout = columns.build();
        int[] outputChannels = Ints.toArray(channels);
        return new OperatorFactory(operatorId, planNodeId, OutputSpoolingOperator.class.getSimpleName(), context -> {
            OutputSpooler spooler = new OutputSpooler(
                    context.pipelineContext(),
                    context.newAggregatedMemoryContext(),
                    encoderFactory.create(context.session(), layout),
                    spoolingManager);
            context.setInfoSupplier(spooler.infoSupplier());
            return new OutputSpoolingOperator(context, outputChannels, spooler);
        });
    }

    private final ExecutionContext context;
    private final int[] channels;
    private final OutputSpooler spooling;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation inputCopy;

    private OutputSpoolingOperator(ExecutionContext context, int[] channels, OutputSpooler spooling)
    {
        this.context = requireNonNull(context, "context is null");
        this.channels = requireNonNull(channels, "channels is null");
        this.spooling = requireNonNull(spooling, "spooling is null");
        this.memory = OperatorMemory.create(context);
        this.inputCopy = memory.allocate("OutputSpoolingInput");
    }

    @Override
    public long inputDemand(long downstream)
    {
        // The client reads every row, and one segment describes many of them
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        // The stock operator may buffer a page until a segment is large enough. The blocks of a
        // stable page are never reused. Any other input gets a detached copy, charged here until
        // the stock operator charges what it buffers.
        Page stable = input.stablePage();
        Page page = stable != null ? stable.getColumns(channels) : input.project(channels).retainFinal(inputCopy, 0);
        spooling.addInput(page);
        inputCopy.release();
        // The stock spooler charges what it buffers through a V1 memory context and ignores the
        // future setBytes() returns, so wait here, where its state is consistent
        context.waitForMemory();
        return emit(output);
    }

    @Override
    public void finish(OperatorOutput output)
    {
        spooling.finish();
        emit(output);
    }

    // The stock operator returns at most one page of segment descriptions per input or finish
    private boolean emit(OperatorOutput output)
    {
        Page segments = spooling.getOutput();
        return segments == null || context.emitOwned(output, segments);
    }

    @Override
    public void close()
    {
        try {
            spooling.close();
        }
        catch (Exception e) {
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
        finally {
            memory.close();
        }
    }
}
