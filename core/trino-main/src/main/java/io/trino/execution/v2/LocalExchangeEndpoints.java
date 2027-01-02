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
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.exchange.LocalExchange.IndexedSource;
import io.trino.operator.exchange.LocalExchange.LocalExchangeSinkFactory;
import io.trino.operator.exchange.LocalExchangeSink;
import io.trino.operator.exchange.LocalExchangeSource;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static java.util.Objects.requireNonNull;

public final class LocalExchangeEndpoints
{
    private LocalExchangeEndpoints() {}

    public static EndpointFactory<Source> source(int operatorId, PlanNodeId id, LocalExchange exchange)
    {
        return new EndpointFactory<>(operatorId, id, "LocalExchangeSource", context -> {
            IndexedSource claim = exchange.claimSource();
            context.setInfoSupplier(claim.source()::getBufferInfo);
            return new Reader(context, claim.source(), OptionalInt.of(claim.index()));
        }, exchange::closeUnusedSources);
    }

    public static EndpointFactory<Source> mergeSource(int operatorId, PlanNodeId id, LocalExchange exchange, List<Type> types, PageWithPositionComparator comparator)
    {
        List<Type> outputTypes = ImmutableList.copyOf(types);
        requireNonNull(comparator, "comparator is null");
        return new EndpointFactory<>(operatorId, id, "LocalMergeSource", context -> {
            // One ordered reader owns all the passthrough queues, one per producer.
            List<LocalExchangeSource> sources = IntStream.range(0, exchange.getBufferCount())
                    .mapToObj(_ -> exchange.getNextSource())
                    .collect(toImmutableList());
            return new MergeSource(
                    context,
                    outputTypes,
                    comparator,
                    () -> sources.stream().map(LocalExchangeSource::pages).collect(toImmutableList()),
                    () -> sources.forEach(LocalExchangeSource::close));
        }, exchange::closeUnusedSources);
    }

    public static EndpointFactory<Sink> sink(int operatorId, PlanNodeId id, LocalExchange exchange, Function<Page, Page> pagePreprocessor)
    {
        return sink(operatorId, id, exchange, pagePreprocessor, true);
    }

    /// @param recordsOutput false if the caller records the rows, because it does not pass on all of them as they are
    static EndpointFactory<Sink> sink(int operatorId, PlanNodeId id, LocalExchange exchange, Function<Page, Page> pagePreprocessor, boolean recordsOutput)
    {
        requireNonNull(pagePreprocessor, "pagePreprocessor is null");
        LocalExchangeSinkFactory factory = exchange.createSinkFactory();
        return new EndpointFactory<>(operatorId, id, "LocalExchangeSink", context -> new Writer(context, factory.createSink(), pagePreprocessor, recordsOutput), () -> {
            // Planning creates all producer factories before any pipeline starts.
            // Other open factories can still bind drivers after this pipeline ends.
            factory.close();
            factory.noMoreSinkFactories();
        });
    }

    private record Reader(ExecutionContext context, LocalExchangeSource source, OptionalInt localPartition)
            implements Source
    {
        @Override
        public void produce(OperatorOutput output)
        {
            LocalMemoryContext memory = context.localMemoryContext();
            while (!source.isFinished()) {
                if (context.pauseIfEvacuated(output::flush)) {
                    continue;
                }
                Page page = source.removePage();
                if (page == null) {
                    ListenableFuture<Void> blocked = source.waitForReading();
                    if (!blocked.isDone()) {
                        // Make the rows already delivered visible downstream before waiting.
                        output.flush();
                    }
                    context.await(blocked, SOURCE);
                    continue;
                }

                // removePage releases queue credit. Keep the page charged
                // until the consumer returns.
                memory.setBytes(page.getRetainedSizeInBytes());
                if (context.isWaitingForMemory()) {
                    // Also before waiting for memory.
                    output.flush();
                }
                context.waitForMemory();
                boolean more;
                try {
                    // Writers queue only stable pages, so a consumer can keep the blocks.
                    more = output.emitFinal(Batch.stable(page));
                }
                finally {
                    // A consumer that keeps the page charges it itself.
                    memory.setBytes(0);
                }
                if (!more) {
                    return;
                }
                context.checkpoint();
            }
        }

        @Override
        public void close()
        {
            source.close();
        }
    }

    private record Writer(ExecutionContext context, LocalExchangeSink sink, Function<Page, Page> pagePreprocessor, boolean recordsOutput)
            implements Sink
    {
        @Override
        public void start()
        {
            context.control().stopWhen(sink.isFinished());
        }

        @Override
        public void awaitCapacity(Runnable beforeWait)
        {
            awaitCredit(beforeWait);
        }

        @Override
        public boolean emit(Batch input)
        {
            // The producer owns the borrowed batch throughout this wait. A
            // different writer may consume the credit before we resume.
            awaitCredit(() -> {});
            if (sink.isFinished().isDone()) {
                return false;
            }
            Page stable = input.stablePage();
            if (stable != null) {
                return add(stable);
            }
            // The producer can reuse its storage once emit returns, so queue
            // a copy, charged to this writer until the queue accounts for it.
            return context.emitCopy(this::add, input);
        }

        private void awaitCredit(Runnable beforeWait)
        {
            ListenableFuture<Void> credit = sink.waitForWriting();
            while (!credit.isDone()) {
                beforeWait.run();
                context.await(credit, OUTPUT);
                credit = sink.waitForWriting();
            }
            if (credit.state() != Future.State.SUCCESS) {
                context.await(credit, OUTPUT);
            }
        }

        private boolean add(Page page)
        {
            Page output = pagePreprocessor.apply(page);
            if (output == page) {
                // A partitioner can compact a whole page in place. Give it
                // its own block references even for an identity layout.
                int[] channels = new int[page.getChannelCount()];
                for (int channel = 0; channel < channels.length; channel++) {
                    channels[channel] = channel;
                }
                output = page.getColumns(channels);
            }
            sink.addPage(output);
            if (recordsOutput) {
                context.recordOutput(output.getSizeInBytes(), output.getPositionCount());
            }
            return !sink.isFinished().isDone();
        }

        @Override
        public void finish()
        {
            sink.finish();
        }

        @Override
        public void close()
        {
            sink.finish();
        }
    }
}
