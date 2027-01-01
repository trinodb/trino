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
package io.trino.exchange;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.opentelemetry.api.trace.Span;
import io.trino.execution.TaskFailureListener;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.OperatorInfo;
import io.trino.operator.RetryPolicy;
import io.trino.spi.QueryId;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.exchange.ExchangeManager;
import io.trino.spi.metrics.Metrics;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static java.util.Objects.requireNonNull;

public class LazyExchangeDataSource
        implements ExchangeDataSource
{
    private final QueryId queryId;
    private final Span querySpan;
    private final ExchangeId exchangeId;
    private final DirectExchangeClientSupplier directExchangeClientSupplier;
    private final LocalMemoryContext memoryContext;
    private final TaskFailureListener taskFailureListener;
    private final RetryPolicy retryPolicy;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final Runnable closedBeforeNoMoreInputsListener;

    private final SettableFuture<Void> initializationFuture = SettableFuture.create();
    private final AtomicReference<ExchangeDataSource> delegate = new AtomicReference<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    @GuardedBy("this")
    private boolean noMoreInputs;

    public LazyExchangeDataSource(
            QueryId queryId,
            ExchangeId exchangeId,
            Span querySpan,
            DirectExchangeClientSupplier directExchangeClientSupplier,
            LocalMemoryContext memoryContext,
            TaskFailureListener taskFailureListener,
            RetryPolicy retryPolicy,
            ExchangeManagerRegistry exchangeManagerRegistry,
            Runnable closedBeforeNoMoreInputsListener)
    {
        this.queryId = requireNonNull(queryId, "queryId is null");
        this.exchangeId = requireNonNull(exchangeId, "exchangeId is null");
        this.querySpan = requireNonNull(querySpan, "querySpan is null");
        this.directExchangeClientSupplier = requireNonNull(directExchangeClientSupplier, "directExchangeClientSupplier is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.taskFailureListener = requireNonNull(taskFailureListener, "taskFailureListener is null");
        this.retryPolicy = requireNonNull(retryPolicy, "retryPolicy is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        this.closedBeforeNoMoreInputsListener = requireNonNull(closedBeforeNoMoreInputsListener, "closedBeforeNoMoreInputsListener is null");
    }

    @Override
    public boolean usesExternalStorage()
    {
        ExchangeDataSource dataSource = delegate.get();
        checkState(dataSource != null, "Exchange data source not initialized yet");
        return dataSource.usesExternalStorage();
    }

    @Override
    public Slice pollPage()
    {
        ExchangeDataSource dataSource = delegate.get();
        if (dataSource == null) {
            return null;
        }
        return dataSource.pollPage();
    }

    @Override
    public boolean isFinished()
    {
        if (closed.get()) {
            return true;
        }
        ExchangeDataSource dataSource = delegate.get();
        if (dataSource == null) {
            return false;
        }
        return dataSource.isFinished();
    }

    @Override
    public void throwIfFailed()
    {
        ExchangeDataSource dataSource = delegate.get();
        if (dataSource != null) {
            dataSource.throwIfFailed();
        }
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        if (closed.get()) {
            return immediateVoidFuture();
        }
        if (!initializationFuture.isDone()) {
            return nonCancellationPropagating(initializationFuture);
        }
        ExchangeDataSource dataSource = delegate.get();
        if (dataSource == null) {
            return immediateVoidFuture();
        }
        return dataSource.isBlocked();
    }

    @Override
    public void addInput(ExchangeInput input)
    {
        boolean initialized = false;
        synchronized (this) {
            if (closed.get()) {
                return;
            }
            ExchangeDataSource dataSource = delegate.get();
            if (dataSource == null) {
                if (input instanceof DirectExchangeInput) {
                    DirectExchangeClient client = directExchangeClientSupplier.get(queryId, exchangeId, querySpan, memoryContext, taskFailureListener, retryPolicy);
                    dataSource = new DirectExchangeDataSource(client);
                }
                else if (input instanceof SpoolingExchangeInput) {
                    ExchangeManager exchangeManager = exchangeManagerRegistry.getExchangeManager();
                    dataSource = new SpoolingExchangeDataSource(exchangeManager.createSource(), memoryContext);
                }
                else if (input instanceof CheckpointExchangeInput) {
                    dataSource = new CheckpointExchangeDataSource(exchangeManagerRegistry.getCheckpointStore(), memoryContext);
                }
                else {
                    throw new IllegalArgumentException("Unexpected input: " + input);
                }
                delegate.set(dataSource);
                initialized = true;
            }
            dataSource.addInput(input);
        }

        if (initialized) {
            initializationFuture.set(null);
        }
    }

    @Override
    public synchronized void noMoreInputs()
    {
        if (closed.get()) {
            return;
        }
        noMoreInputs = true;
        ExchangeDataSource dataSource = delegate.get();
        if (dataSource != null) {
            dataSource.noMoreInputs();
        }
        else {
            // to unblock when no splits are provided (and delegate hasn't been created)
            close();
        }
    }

    @Override
    public OperatorInfo getInfo()
    {
        ExchangeDataSource dataSource = delegate.get();
        if (dataSource == null) {
            return null;
        }
        return dataSource.getInfo();
    }

    @Override
    public Optional<Metrics> getMetrics()
    {
        ExchangeDataSource dataSource = delegate.get();
        if (dataSource == null) {
            return Optional.empty();
        }
        return dataSource.getMetrics();
    }

    @Override
    public void close()
    {
        boolean closedBeforeNoMoreInputs;
        synchronized (this) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            closedBeforeNoMoreInputs = !noMoreInputs;
            ExchangeDataSource dataSource = delegate.get();
            if (dataSource != null) {
                dataSource.close();
            }
        }
        initializationFuture.set(null);
        if (closedBeforeNoMoreInputs) {
            closedBeforeNoMoreInputsListener.run();
        }
    }
}
