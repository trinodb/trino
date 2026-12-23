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
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.exchange.DirectExchangeInput;
import io.trino.exchange.ExchangeEncryptionKey;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClient.FetchGate;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.ExchangeCreditController;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskContext;
import io.trino.operator.WorkProcessor;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.type.Type;
import io.trino.split.RemoteSplit;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.util.Ciphers;
import jakarta.annotation.Nullable;

import java.net.URI;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.SystemSessionProperties.isSourcePagesValidationEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.PageValidations.validateOutputPageTypes;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static java.util.Objects.requireNonNull;

/**
 * An ordered gather needs a separate stream per upstream task. The single
 * reader takes ownership of all current and future locations when it binds.
 */
public final class RemoteMergeExchange
        implements RemoteSplitReceiver
{
    private enum Owner
    {
        FACTORY,
        READER,
        CLOSED,
    }

    private final TaskContext task;
    private final PlanNodeId sourceId;
    private final DirectExchangeClientSupplier clients;
    private final PagesSerdeFactory serdeFactory;
    private final List<Type> types;
    private final PageWithPositionComparator comparator;
    @Nullable
    private final FetchGate fetchGate;
    private final ExchangeId exchangeId;
    // shared by the clients of all upstream tasks, so the merge has one memory budget
    private final Optional<ExchangeCreditController> creditController;
    private final UncheckedCloser resources = UncheckedCloser.create();
    private final SettableFuture<Void> splitsReady = SettableFuture.create();
    private final SettableFuture<Void> failure = SettableFuture.create();

    @GuardedBy("this")
    private final Map<TaskId, DirectExchangeClient> streams = new LinkedHashMap<>();
    @GuardedBy("this")
    private Owner owner = Owner.FACTORY;
    @GuardedBy("this")
    private boolean factoryCreated;
    @GuardedBy("this")
    private boolean recheckOnClose;

    public RemoteMergeExchange(
            TaskContext task,
            PlanNodeId sourceId,
            DirectExchangeClientSupplier clients,
            PagesSerdeFactory serdeFactory,
            List<Type> types,
            PageWithPositionComparator comparator)
    {
        this(task, sourceId, clients, serdeFactory, types, comparator, RemoteExchange.fetchGateForTask(task));
    }

    RemoteMergeExchange(
            TaskContext task,
            PlanNodeId sourceId,
            DirectExchangeClientSupplier clients,
            PagesSerdeFactory serdeFactory,
            List<Type> types,
            PageWithPositionComparator comparator,
            @Nullable FetchGate fetchGate)
    {
        this.task = requireNonNull(task, "task is null");
        this.sourceId = requireNonNull(sourceId, "sourceId is null");
        this.clients = requireNonNull(clients, "clients is null");
        this.serdeFactory = requireNonNull(serdeFactory, "serdeFactory is null");
        this.types = ImmutableList.copyOf(types);
        this.comparator = requireNonNull(comparator, "comparator is null");
        this.fetchGate = fetchGate;
        exchangeId = new ExchangeId("direct-exchange-merge-%s-%s".formatted(task.getTaskId().stageId().id(), sourceId));
        creditController = clients.createMergeCreditController();
    }

    public synchronized EndpointFactory<Source> source(int operatorId)
    {
        checkState(!factoryCreated, "Remote merge already has a source factory");
        factoryCreated = true;
        return new EndpointFactory<>(operatorId, sourceId, "RemoteMergeSource", this::bind, () -> close(Owner.FACTORY));
    }

    private synchronized Source bind(ExecutionContext context)
    {
        checkState(owner == Owner.FACTORY, "Remote merge requires exactly one reader");
        owner = Owner.READER;
        return new MergeSource(context, types, comparator, () -> inputs(context), this::checkForFailure, () -> close(Owner.READER));
    }

    @Override
    public synchronized void addSplit(Split split)
    {
        if (owner == Owner.CLOSED) {
            return;
        }
        checkState(!splitsReady.isDone(), "No more splits already set");
        checkArgument(split.getCatalogHandle().equals(REMOTE_CATALOG_HANDLE) && split.getConnectorSplit() instanceof RemoteSplit, "Expected a remote split");
        RemoteSplit remote = (RemoteSplit) split.getConnectorSplit();
        checkArgument(remote.getExchangeInput() instanceof DirectExchangeInput, "Ordered gather requires direct exchange");
        DirectExchangeInput input = (DirectExchangeInput) remote.getExchangeInput();
        checkArgument(!streams.containsKey(input.getTaskId()), "Duplicate input task %s", input.getTaskId());

        // Each client reports its own buffered bytes, including before the reader binds.
        LocalMemoryContext memory = task.aggregateUserMemoryContext().newLocalMemoryContext(RemoteMergeExchange.class.getSimpleName());
        resources.register(memory::close);
        DirectExchangeClient client = clients.get(task.getTaskId().queryId(), exchangeId, task.getSession().getQuerySpan(), memory, this::sourceTaskFailed, RetryPolicy.NONE, creditController);
        if (fetchGate != null) {
            client.setFetchGate(fetchGate);
        }
        resources.register(client);
        client.addLocation(input.getTaskId(), URI.create(input.getLocation()), input.getNodeInstanceId());
        client.noMoreLocations();
        streams.put(input.getTaskId(), client);
    }

    @Override
    public synchronized void noMoreSplits()
    {
        splitsReady.set(null);
    }

    private void sourceTaskFailed(TaskId taskId, Throwable cause)
    {
        // As in StreamingDirectExchangeBuffer, the coordinator reports the original upstream failure.
        if (!(cause instanceof TrinoException exception && REMOTE_TASK_FAILED.toErrorCode().equals(exception.getErrorCode()))) {
            failure.setException(cause);
        }
        task.sourceTaskFailed(taskId, cause);
    }

    private List<WorkProcessor<Page>> inputs(ExecutionContext context)
    {
        // A failure can arrive while waiting for a different head, a split, or output credit.
        context.observe(failure);
        context.await(splitsReady, SOURCE);
        List<DirectExchangeClient> inputs;
        synchronized (this) {
            inputs = ImmutableList.copyOf(streams.values());
        }
        if (inputs.isEmpty()) {
            return ImmutableList.of();
        }

        PageDeserializer decoder = serdeFactory.createDeserializer(ExchangeEncryptionKey.keyForDirectExchange(task.getSession()).map(Ciphers::deserializeAesEncryptionKey));
        LocalMemoryContext memory = context.localMemoryContext();
        memory.setBytes(decoder.getRetainedSizeInBytes());
        context.waitForMemory();
        boolean validatePages = isSourcePagesValidationEnabled(task.getSession());
        return inputs.stream()
                .map(client -> client.pages().map(serialized -> {
                    Page page = decoder.deserialize(serialized);
                    // Never waits: MergeSource waits for memory after each step of the merge
                    memory.setBytes(decoder.getRetainedSizeInBytes());
                    context.recordNetworkInput(serialized.length(), page.getPositionCount());
                    if (validatePages) {
                        validateOutputPageTypes(page, types, () -> "RemoteMergeExchange(%s) taskId=%s".formatted(sourceId, task.getTaskId()));
                    }
                    return page;
                }))
                .collect(toImmutableList());
    }

    private synchronized void checkForFailure()
    {
        checkForFailure(streams.values());
        recheckOnClose = true;
    }

    private void checkForFailure(Collection<DirectExchangeClient> clients)
    {
        // The first read may never register the observation, and a client stores
        // its failure before scheduling the listener that completes this future.
        if (failure.isDone()) {
            getFutureValue(failure);
        }
        clients.forEach(DirectExchangeClient::throwIfFailed);
    }

    private void close(Owner caller)
    {
        boolean abandoned;
        UncheckedCloseable recheck = null;
        synchronized (this) {
            if (owner != caller) {
                return;
            }
            owner = Owner.CLOSED;
            // Retire the driver's observation before closing clients. A late callback
            // must not fail downstream work, but an earlier failure still wins.
            failure.set(null);
            abandoned = !splitsReady.isDone();
            if (recheckOnClose) {
                // Include splits that arrived between the driver's check and close.
                var inputs = ImmutableList.copyOf(streams.values());
                recheck = () -> checkForFailure(inputs);
            }
            streams.clear();
        }
        // The credit the closing clients release goes to no other client.
        creditController.ifPresent(controller -> controller.setMemoryBudget(0));
        // Resources close in reverse order: the clients close first, then the recheck reads the
        // failures they stored. A null recheck is skipped.
        try (UncheckedCloseable _ = recheck; resources) {
            if (abandoned) {
                task.remoteSourceAbandoned(sourceId);
            }
        }
    }
}
