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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.OperatorInfo;
import io.trino.spi.exchange.ExchangeSource;
import io.trino.spi.metrics.Metrics;

import java.util.Optional;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static java.util.Objects.requireNonNull;

public class SpoolingExchangeDataSource
        implements ExchangeDataSource
{
    private static final Logger log = Logger.get(SpoolingExchangeDataSource.class);

    // This field is not final to allow releasing the memory retained by the ExchangeSource instance.
    // It is modified (assigned to null) when the ExchangeOperator is closed.
    // It is volatile so a thread that sees it cleared also sees the closed metrics assigned before clearing it.
    // Since close can be called at any moment this variable has to be accessed in a safe way (avoiding "check-then-use").
    private volatile ExchangeSource exchangeSource;
    // metrics of the closed exchange source, assigned before exchangeSource is cleared
    private Optional<Metrics> closedMetrics = Optional.empty();
    private final LocalMemoryContext memoryContext;
    @GuardedBy("this")
    private boolean closed;

    public SpoolingExchangeDataSource(ExchangeSource exchangeSource, LocalMemoryContext memoryContext)
    {
        this.exchangeSource = requireNonNull(exchangeSource, "exchangeSource is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
    }

    @Override
    public boolean usesExternalStorage()
    {
        return true;
    }

    @Override
    public Slice pollPage()
    {
        ExchangeSource exchangeSource = this.exchangeSource;
        if (exchangeSource == null) {
            return null;
        }

        Slice data = exchangeSource.read();
        updateMemoryUsage(exchangeSource);
        return data;
    }

    private synchronized void updateMemoryUsage(ExchangeSource exchangeSource)
    {
        // This data source is shared between all ExchangeOperator instances of a pipeline while the
        // memory context belongs to the operator that created it. Once close() completes, that operator
        // may already be destroyed together with its memory context, so the memory usage must not be
        // updated anymore. Synchronizing with close() guarantees no update can slip in after it returns.
        // The usage is read under the same lock, so a delayed poll cannot overwrite a newer charge with
        // a stale usage.
        if (!closed) {
            memoryContext.setBytes(exchangeSource.getMemoryUsage());
        }
    }

    @Override
    public boolean isFinished()
    {
        ExchangeSource exchangeSource = this.exchangeSource;
        if (exchangeSource == null) {
            return true;
        }
        return exchangeSource.isFinished();
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        ExchangeSource exchangeSource = this.exchangeSource;
        if (exchangeSource == null) {
            return immediateVoidFuture();
        }
        return toListenableFuture(exchangeSource.isBlocked());
    }

    @Override
    public void addInput(ExchangeInput input)
    {
        SpoolingExchangeInput spoolingExchangeInput = (SpoolingExchangeInput) input;
        ExchangeSource exchangeSource = this.exchangeSource;
        if (exchangeSource == null) {
            return;
        }
        spoolingExchangeInput.getOutputSelector().ifPresent(exchangeSource::setOutputSelector);
        exchangeSource.addSourceHandles(spoolingExchangeInput.getExchangeSourceHandles());
    }

    @Override
    public void noMoreInputs()
    {
        ExchangeSource exchangeSource = this.exchangeSource;
        if (exchangeSource == null) {
            return;
        }
        exchangeSource.noMoreSourceHandles();
    }

    @Override
    public OperatorInfo getInfo()
    {
        return null;
    }

    @Override
    public Optional<Metrics> getMetrics()
    {
        ExchangeSource exchangeSource = this.exchangeSource;
        if (exchangeSource == null) {
            return closedMetrics;
        }
        return exchangeSource.getMetrics();
    }

    @Override
    public synchronized void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        ExchangeSource exchangeSource = this.exchangeSource;
        try {
            try {
                closedMetrics = exchangeSource.getMetrics();
            }
            catch (RuntimeException e) {
                log.warn(e, "error getting exchange source metrics");
            }
            exchangeSource.close();
        }
        catch (RuntimeException e) {
            log.warn(e, "error closing exchange source");
        }
        finally {
            this.exchangeSource = null;
            memoryContext.setBytes(0);
        }
    }
}
