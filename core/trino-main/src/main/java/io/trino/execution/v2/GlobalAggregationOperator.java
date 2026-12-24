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

import com.google.common.primitives.Ints;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.aggregation.Aggregator;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntUnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.trino.util.MoreLists.mappedCopy;

public final class GlobalAggregationOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, List<AggregatorFactory> aggregatorFactories)
    {
        return createOperatorFactory(operatorId, planNodeId, aggregatorFactories, false);
    }

    /**
     * The planner binds non-spilling global aggregations for the same step.
     * Accumulators must consume raw values and serialized states synchronously
     * without retaining input blocks or slices (including through combine) unless
     * {@code detachBorrowedInput} is enabled to copy borrowed reader columns first.
     * For SINGLE and FINAL, one driver must receive the entire input.
     */
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<AggregatorFactory> aggregatorFactories,
            boolean detachBorrowedInput)
    {
        // Bind a dense page for the accumulators. Load each argument and
        // mask once, without requesting unrelated columns from the batch.
        Map<Integer, Integer> channels = new LinkedHashMap<>();
        IntUnaryOperator remap = channel -> channels.computeIfAbsent(channel, _ -> channels.size());
        List<AggregatorFactory> factories = mappedCopy(aggregatorFactories, factory -> factory.mapInputChannels(remap));
        int[] inputs = Ints.toArray(channels.keySet());
        boolean detach = detachBorrowedInput && inputs.length > 0;
        return new OperatorFactory(
                operatorId,
                planNodeId,
                GlobalAggregationOperator.class.getSimpleName(),
                context -> new GlobalAggregationOperator(context, inputs, factories, detach));
    }

    private final ExecutionContext context;
    private final int[] inputs;
    private final List<AggregatorFactory> factories;
    private final boolean detachBorrowedInput;
    private final LocalMemoryContext memory;
    private final AggregationMetrics metrics = new AggregationMetrics();

    @Nullable
    private List<Aggregator> aggregators;

    private GlobalAggregationOperator(ExecutionContext context, int[] inputs, List<AggregatorFactory> factories, boolean detachBorrowedInput)
    {
        this.context = context;
        this.inputs = inputs;
        this.factories = factories;
        this.detachBorrowedInput = detachBorrowedInput;
        memory = context.localMemoryContext();
    }

    private void initialize()
    {
        if (aggregators == null) {
            aggregators = factories.stream()
                    .map(factory -> factory.createAggregator(metrics))
                    .collect(toImmutableList());
            reserveMemory();
        }
    }

    @Override
    public long inputDemand(long downstream)
    {
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int positionCount = input.positionCount();
        if (positionCount == 0) {
            return true;
        }
        initialize();
        Page page;
        if (inputs.length == 0) {
            page = new Page(positionCount);
        }
        else if (!detachBorrowedInput) {
            page = new Page(positionCount, input.blocks(inputs));
        }
        else {
            Page stable = input.stablePage();
            if (stable != null) {
                page = stable.getColumns(inputs);
            }
            else {
                long live = estimatedBytes();
                page = input.project(inputs).retainFinal(bytes -> {
                    memory.setBytes(saturatedAdd(live, bytes));
                    context.waitForMemory();
                }).page();
            }
        }
        for (Aggregator aggregator : aggregators) {
            aggregator.processPage(page);
        }
        reserveMemory();
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        // A global group exists even if the source produced no pages.
        initialize();
        for (Aggregator aggregator : aggregators) {
            while (!aggregator.prepareFinal(this::updateMemory)) {
                context.waitForMemory();
            }
        }
        reserveMemory();

        PageBuilder builder = new PageBuilder(1, aggregators.stream().map(Aggregator::getType).collect(toImmutableList()));
        builder.declarePosition();
        for (int channel = 0; channel < aggregators.size(); channel++) {
            aggregators.get(channel).evaluate(builder.getBlockBuilder(channel));
        }
        Page page = builder.build();
        // The result replaces the state. Never charge both through the output's waits.
        release();
        context.emitOwned(output, page);
    }

    private void reserveMemory()
    {
        if (!updateMemory()) {
            context.waitForMemory();
        }
    }

    private boolean updateMemory()
    {
        memory.setBytes(estimatedBytes());
        return !context.isWaitingForMemory();
    }

    private long estimatedBytes()
    {
        long bytes = 0;
        for (Aggregator aggregator : aggregators) {
            bytes = saturatedAdd(bytes, aggregator.getEstimatedSize());
        }
        return bytes;
    }

    private void release()
    {
        aggregators = null;
        memory.setBytes(0);
    }

    @Override
    public void close()
    {
        release();
        context.setLatestMetrics(metrics.getMetrics());
    }
}
