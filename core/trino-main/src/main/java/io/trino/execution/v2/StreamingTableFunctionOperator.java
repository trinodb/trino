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
import io.trino.connector.CatalogHandle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.operator.function.PassThroughColumnSpecification;
import io.trino.operator.function.StreamTableFunctionInput;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static java.util.Objects.requireNonNull;

/// Runs a table function whose only source has row semantics. Drives stock's
/// {@link StreamTableFunctionInput} over each batch as it arrives, without buffering.
/// {@link TableFunctionOperator} runs all other table functions with input.
public final class StreamingTableFunctionOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            TableFunctionProcessorProvider tableFunctionProvider,
            CatalogHandle catalogHandle,
            ConnectorTableFunctionHandle functionHandle,
            int properChannelsCount,
            int passThroughSourcesCount,
            List<Integer> requiredChannels,
            List<PassThroughColumnSpecification> passThroughSpecifications,
            List<Type> sourceTypes)
    {
        requireNonNull(planNodeId, "planNodeId is null");
        requireNonNull(tableFunctionProvider, "tableFunctionProvider is null");
        requireNonNull(catalogHandle, "catalogHandle is null");
        requireNonNull(functionHandle, "functionHandle is null");
        checkArgument(properChannelsCount >= 0, "properChannelsCount is negative");
        checkArgument(passThroughSourcesCount >= 0, "passThroughSourcesCount is negative");
        List<Integer> required = ImmutableList.copyOf(requiredChannels);
        List<PassThroughColumnSpecification> passThrough = ImmutableList.copyOf(passThroughSpecifications);
        List<Type> types = ImmutableList.copyOf(sourceTypes);
        return new OperatorFactory(
                operatorId,
                planNodeId,
                StreamingTableFunctionOperator.class.getSimpleName(),
                context -> new StreamingTableFunctionOperator(
                        context,
                        tableFunctionProvider,
                        catalogHandle,
                        functionHandle,
                        properChannelsCount,
                        passThroughSourcesCount,
                        required,
                        passThrough,
                        types));
    }

    private final ExecutionContext context;
    private final TableFunctionProcessorProvider tableFunctionProvider;
    private final ConnectorTableFunctionHandle functionHandle;
    private final ConnectorSession session;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation inputCopy;
    private final LocalMemoryContext processorMemory;
    private final WorkProcessor<Page> outputPages;

    // The page to process next, until it is taken
    @Nullable
    private Page inputPage;
    private boolean inputFinished;
    // Set when the function has used all pages it was given
    private boolean needsInput;
    // Created for the first input page, so a function without input is never opened
    @Nullable
    private TableFunctionDataProcessor processor;

    private StreamingTableFunctionOperator(
            ExecutionContext context,
            TableFunctionProcessorProvider tableFunctionProvider,
            CatalogHandle catalogHandle,
            ConnectorTableFunctionHandle functionHandle,
            int properChannelsCount,
            int passThroughSourcesCount,
            List<Integer> requiredChannels,
            List<PassThroughColumnSpecification> passThroughSpecifications,
            List<Type> sourceTypes)
    {
        this.context = requireNonNull(context, "context is null");
        this.tableFunctionProvider = tableFunctionProvider;
        this.functionHandle = functionHandle;
        this.session = context.session().toConnectorSession(catalogHandle);
        this.memory = OperatorMemory.create(context);
        this.inputCopy = memory.allocate("TableFunctionInput");
        this.processorMemory = context.newLocalMemoryContext(StreamingTableFunctionOperator.class.getSimpleName() + "-TableFunctionDataProcessor");
        this.outputPages = new StreamTableFunctionInput(
                WorkProcessor.create(this::takeInputPage),
                this::openProcessor,
                properChannelsCount,
                passThroughSourcesCount,
                requiredChannels,
                passThroughSpecifications,
                sourceTypes,
                context.aggregateMemoryContext())
                .toOutputPages();
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        // A function may keep the pages it is given, and the output can be a view of the input.
        // The blocks of a stable page are never reused. Any other input is copied.
        Page stable = input.stablePage();
        inputPage = stable != null ? stable : input.retainFinal(inputCopy, 0);
        try {
            return emitOutput(output);
        }
        finally {
            // StreamTableFunctionInput also charges the page, but not until its last result is emitted
            inputCopy.release();
        }
    }

    @Override
    public void finish(OperatorOutput output)
    {
        inputFinished = true;
        emitOutput(output);
    }

    @Override
    public void close()
    {
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(memory);
            closer.register(processorMemory::close);
            closer.register(context.aggregateMemoryContext()::close);
            closer.register(this::closeProcessor);
        }
    }

    private ProcessState<Page> takeInputPage()
    {
        if (inputPage != null) {
            Page page = inputPage;
            inputPage = null;
            return ProcessState.ofResult(page);
        }
        if (inputFinished) {
            return ProcessState.finished();
        }
        needsInput = true;
        return ProcessState.yielded();
    }

    // Returns false when no more input is needed
    private boolean emitOutput(OperatorOutput output)
    {
        needsInput = false;
        while (!needsInput) {
            context.checkpoint();
            boolean ready = outputPages.process();
            context.waitForMemory();
            if (ready) {
                if (outputPages.isFinished()) {
                    return false;
                }
                Page page = outputPages.getResult();
                if (page.getPositionCount() > 0 && !context.emitOwned(output, page)) {
                    return false;
                }
            }
            else if (outputPages.isBlocked()) {
                // An exceptionally completed processor future only wakes this wait, so process()
                // reports the failure, as stock WorkProcessorUtils does.
                context.awaitCompletion(outputPages.getBlockedFuture(), OPERATOR);
            }
        }
        return true;
    }

    private TableFunctionDataProcessor openProcessor()
    {
        processor = tableFunctionProvider.getDataProcessor(session, functionHandle, processorMemory::setBytes);
        return processor;
    }

    private void closeProcessor()
    {
        if (processor == null) {
            return;
        }
        try {
            processor.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
