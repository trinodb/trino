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
import io.trino.metadata.Split;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.function.table.TableFunctionProcessorState;
import io.trino.spi.function.table.TableFunctionProcessorState.Blocked;
import io.trino.spi.function.table.TableFunctionProcessorState.Processed;
import io.trino.spi.function.table.TableFunctionSplitProcessor;
import io.trino.spi.type.Type;
import io.trino.split.EmptySplit;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.SystemSessionProperties.isSourcePagesValidationEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.operator.PageValidations.validateOutputPageTypes;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static java.util.Objects.requireNonNull;

/// Drives one split of a leaf table function (a {@code TableFunctionProcessorNode}
/// with no source input) on a V2 split-driven driver.
public final class LeafTableFunctionSource
        implements Source
{
    public static EndpointFactory<Source> createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            CatalogHandle functionCatalog,
            TableFunctionProcessorProvider provider,
            ConnectorTableFunctionHandle functionHandle,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<Type> types)
    {
        requireNonNull(functionCatalog, "functionCatalog is null");
        requireNonNull(provider, "provider is null");
        requireNonNull(functionHandle, "functionHandle is null");
        requireNonNull(tableCredentials, "tableCredentials is null");
        List<Type> outputTypes = ImmutableList.copyOf(types);
        return new EndpointFactory<>(
                operatorId,
                planNodeId,
                LeafTableFunctionSource.class.getSimpleName(),
                context -> new LeafTableFunctionSource(context, functionCatalog, provider, functionHandle, tableCredentials, outputTypes));
    }

    private final ExecutionContext context;
    private final TableFunctionProcessorProvider provider;
    private final ConnectorTableFunctionHandle functionHandle;
    private final Optional<ConnectorTableCredentials> tableCredentials;
    private final ConnectorSession session;
    private final List<Type> types;
    private final boolean validateOutput;
    private final LocalMemoryContext processorMemory;

    @Nullable
    private ConnectorSplit split;
    @Nullable
    private TableFunctionSplitProcessor processor;
    private boolean closed;

    private LeafTableFunctionSource(
            ExecutionContext context,
            CatalogHandle functionCatalog,
            TableFunctionProcessorProvider provider,
            ConnectorTableFunctionHandle functionHandle,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<Type> types)
    {
        this.context = requireNonNull(context, "context is null");
        this.provider = provider;
        this.functionHandle = functionHandle;
        this.tableCredentials = tableCredentials;
        this.session = context.session().toConnectorSession(functionCatalog);
        this.types = types;
        this.validateOutput = isSourcePagesValidationEnabled(context.session());
        this.processorMemory = context.newLocalMemoryContext(LeafTableFunctionSource.class.getSimpleName() + "-TableFunctionSplitProcessor");
    }

    @Override
    public void start(Optional<Split> split)
    {
        checkState(!closed, "Leaf table function is closed");
        checkState(this.split == null, "Leaf table function already started");
        this.split = split.orElseThrow(() -> new IllegalArgumentException("Missing split")).getConnectorSplit();
    }

    @Override
    public void produce(OperatorOutput output)
    {
        checkState(!closed, "Leaf table function is not running");
        if (split == null || split instanceof EmptySplit) {
            return;
        }
        Runnable beforeWait = output::flush;
        while (true) {
            if (context.pauseIfOverBudget(beforeWait)) {
                continue;
            }
            if (processor == null) {
                output.awaitCapacity(beforeWait);
                if (context.pauseIfOverBudget(beforeWait)) {
                    continue;
                }
                processor = provider.getSplitProcessor(session, functionHandle, tableCredentials, split, processorMemory::setBytes);
            }
            // The processor can grow its memory without returning rows, so wait here rather than only on emit
            if (context.isWaitingForMemory()) {
                beforeWait.run();
                context.waitForMemory();
                continue;
            }
            TableFunctionProcessorState state = processor.process();
            if (state == FINISHED) {
                return;
            }
            if (state instanceof Blocked blocked) {
                beforeWait.run();
                context.awaitCompletion(blocked.getFuture(), SOURCE);
                continue;
            }
            Processed processed = (Processed) state;
            if (processed.isUsedInput()) {
                throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "Invalid state, as no input has been provided: " + state);
            }
            Page page = processed.getResult();
            if (page == null) {
                context.checkpoint();
                continue;
            }
            if (validateOutput) {
                validateOutputPageTypes(page, types, this::debugContext);
            }
            if (page.getPositionCount() == 0) {
                context.checkpoint();
                continue;
            }
            if (!context.emitOwned(output, page)) {
                return;
            }
            context.checkpoint();
        }
    }

    private String debugContext()
    {
        return "LeafTableFunctionSource(%s); taskId=%s; operatorId=%s".formatted(
                functionHandle,
                context.taskId(),
                context.operatorId());
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        TableFunctionSplitProcessor active = processor;
        processor = null;
        try {
            if (active != null) {
                active.close();
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        finally {
            processorMemory.close();
        }
    }
}
