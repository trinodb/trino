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

import io.trino.operator.AggregationMetrics;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.Work;
import io.trino.operator.aggregation.Aggregator;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import jakarta.annotation.Nullable;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;

import static io.trino.util.MoreLists.mappedCopy;
import static java.util.Objects.requireNonNull;

/// The statistics a table writer or finisher collects beside its own work, charged as
/// operator state. Global statistics are one group of accumulators. Grouped statistics,
/// such as Hive's for each partition, run in stock's in-memory hash aggregation, which
/// like stock's never spills, and holds a partial step's groups until the end. The owner
/// passes only pages that no producer reuses, so an accumulator may keep a view of its input.
final class WriteStatistics
{
    // As in stock
    private static final int EXPECTED_GROUPS = 200;

    private final ExecutionContext context;
    private final OperatorMemory.Allocation allocation;
    private final boolean grouped;
    private List<Aggregator> aggregators = List.of();
    @Nullable
    private InMemoryHashAggregationBuilder hashAggregation;

    /// Global statistics have no grouping channels. Grouped ones have one result row for
    /// each key in the grouping channels.
    WriteStatistics(ExecutionContext context, OperatorMemory memory, List<AggregatorFactory> factories, Step step, List<Type> groupingTypes, List<Integer> groupingChannels, FlatHashStrategyCompiler hashStrategyCompiler)
    {
        this.context = requireNonNull(context, "context is null");
        allocation = memory.allocate(WriteStatistics.class.getSimpleName());
        grouped = !groupingChannels.isEmpty();
        if (!grouped) {
            aggregators = mappedCopy(factories, AggregatorFactory::createAggregator);
            return;
        }
        // Without a memory bound, a partial step never flushes early. The builder may
        // report its memory before it is assigned, while nothing is charged yet.
        // Per-field state: write statistics keep few groups and are not a hot path.
        hashAggregation = new InMemoryHashAggregationBuilder(factories, step, EXPECTED_GROUPS, groupingTypes, groupingChannels, false, context.session(), Optional.empty(), Optional.empty(), hashStrategyCompiler, null, this::updateMemory, new AggregationMetrics());
        allocation.set(estimatedBytes());
    }

    boolean grouped()
    {
        return grouped;
    }

    List<Type> types()
    {
        if (hashAggregation != null) {
            return hashAggregation.buildTypes();
        }
        return mappedCopy(aggregators, Aggregator::getType);
    }

    void add(Page page)
    {
        if (hashAggregation != null) {
            Work<?> work = hashAggregation.processPage(page);
            while (!work.process()) {
                context.waitForMemory();
            }
        }
        for (Aggregator aggregator : aggregators) {
            aggregator.processPage(page);
        }
        allocation.set(estimatedBytes());
        context.waitForMemory();
    }

    /// Writes the one result row from firstChannel on, at the builder's last declared
    /// position. The result replaces the state, so the state is released.
    void evaluate(PageBuilder builder, int firstChannel)
    {
        for (Aggregator aggregator : aggregators) {
            while (!aggregator.prepareFinal(this::updateMemory)) {
                context.waitForMemory();
            }
        }
        allocation.set(estimatedBytes());
        context.waitForMemory();
        for (int i = 0; i < aggregators.size(); i++) {
            aggregators.get(i).evaluate(builder.getBlockBuilder(firstChannel + i));
        }
        aggregators = List.of();
        allocation.release();
    }

    /// Hands the consumer the grouped result pages, each row a group's keys, then its
    /// statistics, until the consumer returns false. A group exists only for a row it
    /// read. The result replaces the state, so the state is released before the last
    /// page is handed over, or once the consumer stops.
    void evaluateGroups(Predicate<Page> consumer)
    {
        InMemoryHashAggregationBuilder builder = requireNonNull(hashAggregation, "hashAggregation is null");
        try {
            // Preparing the final states may grow them
            Iterator<Page> pages = builder.buildResult().iterator();
            context.waitForMemory();
            // One row for each group, without building a page past the last
            long remaining = builder.getGroupCount();
            while (remaining > 0) {
                context.checkpoint();
                Page page = pages.next();
                remaining -= page.getPositionCount();
                if (remaining == 0) {
                    releaseHashAggregation();
                }
                if (!consumer.test(page)) {
                    return;
                }
            }
        }
        finally {
            releaseHashAggregation();
        }
    }

    private void releaseHashAggregation()
    {
        hashAggregation = null;
        allocation.release();
    }

    private boolean updateMemory()
    {
        allocation.set(estimatedBytes());
        return !context.isWaitingForMemory();
    }

    private long estimatedBytes()
    {
        if (hashAggregation != null) {
            return hashAggregation.getSizeInMemory();
        }
        long bytes = 0;
        for (Aggregator aggregator : aggregators) {
            bytes += aggregator.getEstimatedSize();
        }
        return bytes;
    }
}
