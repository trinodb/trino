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
package io.trino.client.direct;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.opentelemetry.api.trace.Span;
import io.trino.dispatcher.DispatchManager;
import io.trino.dispatcher.DispatchQuery;
import io.trino.exchange.ExchangeDataSource;
import io.trino.exchange.ExchangeEncryptionKey;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.exchange.LazyExchangeDataSource;
import io.trino.execution.QueryManager;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.QueryState;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.RetryPolicy;
import io.trino.server.SessionContext;
import io.trino.server.protocol.Slug;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.type.Type;
import io.trino.util.Ciphers;
import org.intellij.lang.annotations.Language;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.SystemSessionProperties.DIRECT_TRINO_CLIENT_FAULT_TOLERANT_EXECUTION_ENABLED;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.execution.QueryState.FINISHING;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.operator.RetryPolicy.TASK;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;

public class DirectTrinoClient
{
    private final DispatchManager dispatchManager;
    private final QueryManager queryManager;
    private final DirectExchangeClientSupplier directExchangeClientSupplier;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final BlockEncodingSerde blockEncodingSerde;
    private final long heartBeatIntervalMillis;
    private final RetryPolicy configuredRetryPolicy;
    private final boolean faultTolerantExecutionEnabledByDefault;

    public DirectTrinoClient(
            DispatchManager dispatchManager,
            QueryManager queryManager,
            QueryManagerConfig queryManagerConfig,
            DirectExchangeClientSupplier directExchangeClientSupplier,
            ExchangeManagerRegistry exchangeManagerRegistry,
            BlockEncodingSerde blockEncodingSerde)
    {
        this.dispatchManager = requireNonNull(dispatchManager, "dispatchManager is null");
        this.queryManager = requireNonNull(queryManager, "queryManager is null");
        this.directExchangeClientSupplier = requireNonNull(directExchangeClientSupplier, "directExchangeClientSupplier is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
        this.heartBeatIntervalMillis = queryManagerConfig.getClientTimeout().toMillis() / 2;
        this.configuredRetryPolicy = queryManagerConfig.getRetryPolicy();
        this.faultTolerantExecutionEnabledByDefault = queryManagerConfig.isDirectTrinoClientFaultTolerantExecutionEnabled();
    }

    public DispatchQuery execute(SessionContext sessionContext, @Language("SQL") String sql, QueryResultsListener queryResultsListener)
    {
        // When fault-tolerant execution support is opted out of, fall back to the legacy behavior of forcing
        // retry_policy=NONE, because DirectExchangeClient cannot consume the spooling exchange used under TASK retry.
        if (!isFaultTolerantExecutionEnabled(sessionContext)) {
            String sessionRetryPolicy = sessionContext.getSystemProperties().get(RETRY_POLICY);
            if (configuredRetryPolicy == TASK || TASK.name().equalsIgnoreCase(sessionRetryPolicy)) {
                sessionContext = sessionContext.withSystemProperty(RETRY_POLICY, NONE.name());
            }
        }

        // create the query and wait for it to be dispatched
        QueryId queryId = dispatchManager.createQueryId();
        getQueryFuture(dispatchManager.createQuery(queryId, Span.getInvalid(), Slug.createNew(), sessionContext, sql));
        getQueryFuture(dispatchManager.waitForDispatched(queryId));
        DispatchQuery dispatchQuery = dispatchManager.getQuery(queryId);
        if (dispatchQuery.getState().isDone()) {
            return dispatchQuery;
        }

        // read all output data. LazyExchangeDataSource transparently handles both streaming
        // (NONE/QUERY retry policy) and spooling (TASK retry policy / fault-tolerant execution) exchanges,
        // so this works regardless of the retry policy the query ends up running under.
        try (ExchangeDataSource exchangeDataSource = createExchangeDataSource(dispatchQuery)) {
            queryManager.setOutputInfoListener(queryId, outputInfo -> {
                // the listener is executed concurrently, so the call back must be synchronized to avoid a race between adding inputs and setting no more inputs
                synchronized (this) {
                    queryResultsListener.setOutputColumns(outputInfo.getColumnNames(), outputInfo.getColumnTypes());

                    outputInfo.drainInputs(exchangeDataSource::addInput);
                    if (outputInfo.isNoMoreInputs()) {
                        exchangeDataSource.noMoreInputs();
                    }
                }
            });

            PagesSerdeFactory serdeFactory = createExchangePagesSerdeFactory(blockEncodingSerde, dispatchQuery.getSession());
            // The deserializer is created lazily because the encryption key depends on whether the exchange
            // uses external storage (spooling) or direct exchange, which is only known once the first input arrives.
            PageDeserializer pageDeserializer = null;
            ListenableFuture<Void> exchangeDataSourceBlocked = null;
            for (QueryState state = queryManager.getQueryState(queryId);
                    (state != FAILED) &&
                            !exchangeDataSource.isFinished() &&
                            !(dispatchQuery.getState() == FINISHING && dispatchQuery.getFullQueryInfo().getStages().isEmpty());
                    state = queryManager.getQueryState(queryId)) {
                for (Slice serializedPage = exchangeDataSource.pollPage(); serializedPage != null; serializedPage = exchangeDataSource.pollPage()) {
                    // record heartbeat for each page to avoid query timeout during large result sets
                    dispatchQuery.recordHeartbeat();
                    if (pageDeserializer == null) {
                        Optional<Slice> encryptionKey = ExchangeEncryptionKey.keyFor(dispatchQuery.getSession(), exchangeDataSource);
                        pageDeserializer = serdeFactory.createDeserializer(encryptionKey.map(Ciphers::deserializeAesEncryptionKey));
                    }
                    Page page = pageDeserializer.deserialize(serializedPage);
                    queryResultsListener.consumeOutputPage(page);
                }

                if (exchangeDataSource.isFinished()) {
                    break;
                }

                // Cache the blocked future across query state transitions: a discarded future absorbs the
                // wakeup on StreamingDirectExchangeBuffer, which can stall the client until the next state change.
                if (exchangeDataSourceBlocked == null || exchangeDataSourceBlocked.isDone()) {
                    exchangeDataSourceBlocked = exchangeDataSource.isBlocked();
                    if (exchangeDataSourceBlocked.isDone()) {
                        continue;
                    }
                }
                ListenableFuture<QueryState> stateChange = queryManager.getStateChange(queryId, state);
                try {
                    ListenableFuture<Object> anyCompleteFuture = whenAnyComplete(ImmutableList.of(stateChange, exchangeDataSourceBlocked));
                    getQueryFutureWithHeartbeats(anyCompleteFuture, dispatchQuery);
                }
                finally {
                    // The query keeps a listener for each pending future, and a query can produce many pages without changing state
                    stateChange.cancel(true);
                }
            }
        }

        // wait for the query to be totally finished
        queryManager.resultsConsumed(queryId);
        for (QueryState queryState = queryManager.getQueryState(queryId); !queryState.isDone(); queryState = queryManager.getQueryState(queryId)) {
            getQueryFuture(queryManager.getStateChange(queryId, queryState));
        }

        return dispatchQuery;
    }

    private boolean isFaultTolerantExecutionEnabled(SessionContext sessionContext)
    {
        // The session is not built yet at this point, so read the raw property the client set (if any),
        // falling back to the configured default. This mirrors how the legacy retry_policy override was resolved.
        String override = sessionContext.getSystemProperties().get(DIRECT_TRINO_CLIENT_FAULT_TOLERANT_EXECUTION_ENABLED);
        if (override != null) {
            return Boolean.parseBoolean(override);
        }
        return faultTolerantExecutionEnabledByDefault;
    }

    private ExchangeDataSource createExchangeDataSource(DispatchQuery dispatchQuery)
    {
        return new LazyExchangeDataSource(
                dispatchQuery.getQueryId(),
                new ExchangeId("direct-exchange-query-results"),
                Span.current(),
                directExchangeClientSupplier,
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "Query"),
                queryManager::outputTaskFailed,
                getRetryPolicy(dispatchQuery.getSession()),
                exchangeManagerRegistry,
                // the query output is read by a single consumer, so nothing waits for buffers it abandons
                () -> {});
    }

    private void getQueryFutureWithHeartbeats(ListenableFuture<Object> anyCompleteFuture, DispatchQuery dispatchQuery)
    {
        while (!anyCompleteFuture.isDone()) {
            try {
                anyCompleteFuture.get(heartBeatIntervalMillis, TimeUnit.MILLISECONDS);
                // some time elapsed, so record a heartbeat
                dispatchQuery.recordHeartbeat();
            }
            catch (TimeoutException e) {
                // continue waiting until the query state changes or the exchange client is blocked.
                // we need to periodically record the heartbeat to prevent the query from being canceled
                dispatchQuery.recordHeartbeat();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Thread interrupted", e);
            }
            catch (ExecutionException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Error processing query", e.getCause());
            }
        }
    }

    private static <T> void getQueryFuture(ListenableFuture<T> future)
    {
        try {
            future.get();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Thread interrupted", e);
        }
        catch (ExecutionException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Error processing query", e.getCause());
        }
    }

    public interface QueryResultsListener
    {
        void setOutputColumns(List<String> columnNames, List<Type> columnTypes);

        void consumeOutputPage(Page page);
    }
}
