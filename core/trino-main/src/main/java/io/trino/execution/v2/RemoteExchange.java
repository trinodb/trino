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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.trino.exchange.ExchangeDataSource;
import io.trino.exchange.ExchangeEncryptionKey;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.exchange.LazyExchangeDataSource;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClient.FetchGate;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.split.RemoteSplit;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.util.Ciphers;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.SystemSessionProperties.isSourcePagesValidationEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.PageValidations.validateOutputPageTypes;
import static java.util.Objects.requireNonNull;

/**
 * One unordered remote input per pipeline. Locations can arrive before binding
 * and after the factory closes. Each reader has its own page decoder.
 */
public final class RemoteExchange
        implements RemoteSplitReceiver
{
    private final PlanNodeId sourceId;
    private final PagesSerdeFactory serdeFactory;
    private final List<Type> types;
    private final boolean validatePages;
    private final LocalMemoryContext bufferMemory;
    private final ExchangeDataSource input;
    // One reference for the factory, plus one per bound reader.
    private final AtomicInteger references = new AtomicInteger(1);
    @GuardedBy("this")
    private boolean factoryCreated;
    @GuardedBy("this")
    private ListenableFuture<Void> blocked = immediateVoidFuture();

    public RemoteExchange(
            TaskContext task,
            PlanNodeId sourceId,
            DirectExchangeClientSupplier clients,
            PagesSerdeFactory serdeFactory,
            RetryPolicy retryPolicy,
            ExchangeManagerRegistry exchangeManagerRegistry,
            List<Type> types)
    {
        this(task, sourceId, clients, serdeFactory, retryPolicy, exchangeManagerRegistry, types, fetchGateForTask(task));
    }

    // The stock HTTP page clients fetch in the background on their own threads. Under a dynamic
    // query budget the gate holds new fetches while the query is evacuated or over its budget,
    // and resumes them once it may grow, as the V2 sources pause at intake.
    @Nullable
    static FetchGate fetchGateForTask(TaskContext task)
    {
        return requireNonNull(task, "task is null")
                .getQueryContext()
                .getDynamicQueryBudget()
                .map(budget -> new FetchGate()
                {
                    @Override
                    public boolean isOpen()
                    {
                        return !budget.isPausedOrOverBudget();
                    }

                    @Override
                    public ListenableFuture<Void> whenOpen()
                    {
                        return budget.whenAllowedToGrow();
                    }
                })
                .orElse(null);
    }

    RemoteExchange(
            TaskContext task,
            PlanNodeId sourceId,
            DirectExchangeClientSupplier clients,
            PagesSerdeFactory serdeFactory,
            RetryPolicy retryPolicy,
            ExchangeManagerRegistry exchangeManagerRegistry,
            List<Type> types,
            @Nullable FetchGate fetchGate)
    {
        this.sourceId = requireNonNull(sourceId, "sourceId is null");
        this.serdeFactory = requireNonNull(serdeFactory, "serdeFactory is null");
        this.types = ImmutableList.copyOf(types);
        validatePages = isSourcePagesValidationEnabled(task.getSession());
        TaskId taskId = task.getTaskId();
        bufferMemory = task.aggregateUserMemoryContext().newLocalMemoryContext(RemoteExchange.class.getSimpleName());
        DirectExchangeClientSupplier gatedClients = fetchGate == null ? clients : (queryId, exchangeId, parentSpan, memoryContext, taskFailureListener, clientRetryPolicy) -> {
            DirectExchangeClient client = clients.get(queryId, exchangeId, parentSpan, memoryContext, taskFailureListener, clientRetryPolicy);
            client.setFetchGate(fetchGate);
            return client;
        };
        input = new LazyExchangeDataSource(
                taskId.queryId(),
                new ExchangeId("direct-exchange-%s-%s".formatted(taskId.stageId().id(), sourceId)),
                task.getSession().getQuerySpan(),
                gatedClients,
                bufferMemory,
                task::sourceTaskFailed,
                retryPolicy,
                exchangeManagerRegistry,
                () -> task.remoteSourceAbandoned(sourceId));
    }

    public synchronized EndpointFactory<Source> source(int operatorId)
    {
        checkState(!factoryCreated, "Remote exchange already has a source factory");
        factoryCreated = true;
        return new EndpointFactory<>(operatorId, sourceId, "RemoteExchangeSource", Reader::new, this::release);
    }

    @Override
    public void addSplit(Split split)
    {
        checkArgument(split.getCatalogHandle().equals(REMOTE_CATALOG_HANDLE), "split is not a remote split");
        input.addInput(((RemoteSplit) split.getConnectorSplit()).getExchangeInput());
    }

    @Override
    public void noMoreSplits()
    {
        input.noMoreInputs();
    }

    // The streaming buffer wakes one waiter per page. A reader that stops while
    // blocked must not consume the only wakeup for the remaining readers.
    private synchronized ListenableFuture<Void> waitForInput()
    {
        if (blocked.isDone()) {
            blocked = input.isBlocked();
        }
        return blocked;
    }

    private void release()
    {
        if (references.decrementAndGet() == 0) {
            try {
                input.close();
            }
            finally {
                bufferMemory.close();
            }
        }
    }

    private final class Reader
            implements Source
    {
        private final ExecutionContext context;
        @Nullable
        private PageDeserializer deserializer;
        @Nullable
        private UncheckedCloseable recheckOnClose;
        private boolean closed;

        private Reader(ExecutionContext context)
        {
            this.context = context;
            context.setInfoSupplier(input::getInfo);
            // all readers share the input, so its metrics are reported once for the pipeline
            context.setPipelineOperatorMetricsSupplier(() -> input.getMetrics().orElse(Metrics.EMPTY));
            references.incrementAndGet();
        }

        @Override
        public void produce(OperatorOutput output)
        {
            LocalMemoryContext memory = context.localMemoryContext();
            while (!input.isFinished()) {
                if (context.pauseIfEvacuated(output::flush)) {
                    continue;
                }
                // Wait for sink capacity before polling so a full downstream buffer stops
                // both page decoding and exchange client refetches. Pass a no-op because
                // TaskOutputSink.flush() would wait for the full buffer inside the sink, where
                // input pruning (a downstream proof that this source's rows are no longer
                // needed, such as an empty join build side) cannot end the wait.
                output.awaitCapacity(() -> {});
                if (context.pauseIfEvacuated(output::flush)) {
                    continue;
                }
                if (input.isFinished()) {
                    break;
                }
                Slice serialized = input.pollPage();
                if (serialized == null) {
                    ListenableFuture<Void> blocked = waitForInput();
                    if (!blocked.isDone()) {
                        // Make the rows already delivered visible downstream before waiting.
                        output.flush();
                    }
                    // A spooling source fails its wakeup with the raw storage error. Its
                    // next poll throws the classified error that task retries depend on.
                    context.awaitCompletion(blocked, SOURCE);
                    continue;
                }

                // The first split determines whether the session exchange key applies.
                if (deserializer == null) {
                    deserializer = serdeFactory.createDeserializer(ExchangeEncryptionKey.keyFor(context.session(), input)
                            .map(Ciphers::deserializeAesEncryptionKey));
                }
                Page page = deserializer.deserialize(serialized);
                memory.setBytes(deserializer.getRetainedSizeInBytes() + page.getRetainedSizeInBytes());
                context.recordNetworkInput(serialized.length(), page.getPositionCount());
                if (validatePages) {
                    validateOutputPageTypes(page, types, () -> "RemoteExchange(%s) taskId=%s".formatted(sourceId, context.taskId()));
                }
                if (context.isWaitingForMemory()) {
                    // Also before waiting for memory.
                    output.flush();
                }
                context.waitForMemory();
                boolean more;
                try {
                    // The decoder never reuses a page, so a consumer can keep its blocks.
                    more = output.emitFinal(Batch.stable(page));
                }
                finally {
                    // A consumer that keeps the page charges it itself.
                    memory.setBytes(deserializer.getRetainedSizeInBytes());
                }
                if (!more) {
                    return;
                }
                context.checkpoint();
            }
        }

        @Override
        public void checkForFailure()
        {
            // A successful wake says nothing about the next poll. Never take a peer's page.
            input.throwIfFailed();
            // Only arm this after a successful check. The buffer retains failures across
            // close, including a failure stored while the last reader releases its reference.
            recheckOnClose = input::throwIfFailed;
        }

        @Override
        public void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            // Resources close in reverse order: release this reader's reference first, then
            // recheck for a failure the input stored meanwhile. A null recheck is skipped.
            try (UncheckedCloseable _ = recheckOnClose;
                    UncheckedCloseable _ = RemoteExchange.this::release) {
                deserializer = null;
                context.localMemoryContext().setBytes(0);
            }
        }
    }
}
