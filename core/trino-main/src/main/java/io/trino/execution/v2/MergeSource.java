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

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.WorkProcessor;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.util.MergeSortedPages.mergeSortedPages;

/**
 * One driver merges an ordered stream from each local queue or remote task.
 * Bind the inputs before factory closure, but wait for remote splits only on first read.
 */
final class MergeSource
        implements Source
{
    private final ExecutionContext context;
    private final List<Type> types;
    private final PageWithPositionComparator comparator;
    private final Supplier<List<WorkProcessor<Page>>> inputs;
    private final Runnable checkForFailure;
    private final Runnable onClose;
    @Nullable
    private WorkProcessor<Page> pages;

    MergeSource(ExecutionContext context, List<Type> types, PageWithPositionComparator comparator, Supplier<List<WorkProcessor<Page>>> inputs, Runnable onClose)
    {
        this(context, types, comparator, inputs, () -> {}, onClose);
    }

    MergeSource(
            ExecutionContext context,
            List<Type> types,
            PageWithPositionComparator comparator,
            Supplier<List<WorkProcessor<Page>>> inputs,
            Runnable checkForFailure,
            Runnable onClose)
    {
        this.context = context;
        this.types = types;
        this.comparator = comparator;
        this.inputs = inputs;
        this.checkForFailure = checkForFailure;
        this.onClose = onClose;
    }

    @Override
    public void produce(OperatorOutput output)
    {
        // TODO: WorkProcessor and yieldSignal() are temporary glue for the V1 MergeSortedPages.
        //  Drop them once a V2-native merge reads its inputs and charges OperatorMemory itself.
        if (pages == null) {
            List<WorkProcessor<Page>> streams = inputs.get();
            // MergeSortedPages requires at least one stream and accounts for the heads and output builder.
            pages = streams.isEmpty() ? WorkProcessor.of() : mergeSortedPages(
                    streams,
                    comparator,
                    types,
                    OptionalLong.empty(),
                    context.aggregateMemoryContext(),
                    context.yieldSignal());
        }
        while (true) {
            if (context.pauseIfEvacuated(output::flush)) {
                continue;
            }
            boolean ready = pages.process();
            if (context.isWaitingForMemory()) {
                // Make the rows already delivered visible downstream before waiting.
                output.flush();
            }
            context.waitForMemory();
            if (ready) {
                if (pages.isFinished()) {
                    return;
                }
                // The merge builds each page afresh, so a consumer can keep its blocks.
                if (!output.emitFinal(Batch.stable(pages.getResult()))) {
                    return;
                }
                context.checkpoint();
            }
            else if (pages.isBlocked()) {
                ListenableFuture<Void> blocked = pages.getBlockedFuture();
                if (!blocked.isDone()) {
                    // Also before waiting for an input.
                    output.flush();
                }
                context.await(blocked, SOURCE);
            }
            else {
                context.checkpoint();
            }
        }
    }

    @Override
    public void checkForFailure()
    {
        checkForFailure.run();
    }

    @Override
    public void close()
    {
        pages = null;
        onClose.run();
    }
}
