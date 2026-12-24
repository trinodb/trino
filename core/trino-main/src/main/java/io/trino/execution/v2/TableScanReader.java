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
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.split.EmptySplit;
import io.trino.split.PageSourceProvider;
import io.trino.split.PageSourceProviderFactory;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.getCausalChain;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static java.util.Objects.requireNonNull;

/**
 * Reads a driver's split through the connector's page source, waiting
 * through the execution context, and records the connector's physical input
 * and metrics in the scan's operator statistics.
 */
final class TableScanReader
        implements UncheckedCloseable
{
    /**
     * The factory holds one reference to the connector state shared by its
     * readers, released when the pipeline closes the factory. Each reader
     * holds its own reference until it closes.
     */
    record Scan(
            PageSourceProvider pageSourceProvider,
            TableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter,
            ListenableFuture<?> localBuildReady)
    {
        Scan
        {
            requireNonNull(pageSourceProvider, "pageSourceProvider is null");
            requireNonNull(table, "table is null");
            requireNonNull(tableCredentials, "tableCredentials is null");
            columns = ImmutableList.copyOf(columns);
            requireNonNull(dynamicFilter, "dynamicFilter is null");
            requireNonNull(localBuildReady, "localBuildReady is null");
        }

        static Scan bind(
                PageSourceProviderFactory pageSourceProviderFactory,
                TableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                AggregatedMemoryContext pageSourceProviderMemoryContext,
                ListenableFuture<?> localBuildReady)
        {
            PageSourceProvider pageSourceProvider = pageSourceProviderFactory.createPageSourceProvider(table.catalogHandle(), pageSourceProviderMemoryContext);
            return new Scan(pageSourceProvider, table, tableCredentials, columns, dynamicFilter, localBuildReady);
        }

        void release()
        {
            pageSourceProvider.release();
        }
    }

    private final ExecutionContext context;
    private final Scan scan;
    private final PageSourceMemory pageSourceMemory;

    @Nullable
    private Split split;
    @Nullable
    private ConnectorPageSource pageSource;
    private boolean started;
    private boolean closed;

    // input already recorded in the operator stats
    private long processedPositions;
    private long physicalBytes;
    private long physicalPositions;
    private long readTimeNanos;

    TableScanReader(ExecutionContext context, Scan scan, LocalMemoryContext pageSourceMemory)
    {
        this.context = requireNonNull(context, "context is null");
        this.scan = requireNonNull(scan, "scan is null");
        this.pageSourceMemory = new PageSourceMemory(pageSourceMemory);
        // last, so a failed bind holds no reference
        scan.pageSourceProvider().retain();
    }

    public void start(Optional<Split> split)
    {
        checkState(!started && !closed, "Table scan was already started or closed");
        Split scanSplit = split.orElseThrow(() -> new IllegalArgumentException("Table scan requires a split"));
        checkArgument(scanSplit.getCatalogHandle().equals(scan.table().catalogHandle()), "Split %s is not for table %s", scanSplit, scan.table());
        started = true;
        this.split = scanSplit;

        // The placeholder empty split of a scan without splits reads nothing, so its
        // probe can finish before the build and stop it early, as in stock
        if (!(scanSplit.getConnectorSplit() instanceof EmptySplit)) {
            // also when done, so a failed or cancelled build fails the scan
            context.await(scan.localBuildReady(), OPERATOR);
        }
    }

    boolean isOpen()
    {
        return pageSource != null;
    }

    private void open()
    {
        checkState(started && !closed, "Table scan is not running");
        checkState(pageSource == null, "Table scan is already open");
        if (!scan.dynamicFilter().getCurrentPredicate().isAll()) {
            context.recordDynamicFilterSplitProcessed(1);
        }
        if (split.getConnectorSplit() instanceof EmptySplit) {
            pageSource = new EmptyPageSource();
        }
        else {
            pageSource = scan.pageSourceProvider().createPageSource(
                    context.session(),
                    split,
                    scan.table(),
                    scan.tableCredentials(),
                    scan.columns(),
                    scan.dynamicFilter(),
                    pageSourceMemory);
        }
    }

    /**
     * Returns null only at the end of the split. Lazy blocks of the returned
     * page can be loaded only until the next call or close, but loaded blocks
     * remain valid. The reader calls {@code beforeWait} each time it is about
     * to wait for the connector or its memory reservation.
     */
    @Nullable
    public SourcePage nextSourcePage(Runnable beforeWait, Runnable awaitCapacity)
    {
        checkState(started && !closed, "Table scan is not running");
        if (pageSource == null) {
            open();
        }
        while (!pageSource.isFinished()) {
            CompletableFuture<?> blocked = pageSource.isBlocked();
            if (!blocked.isDone()) {
                beforeWait.run();
                context.awaitCompletion(blocked, SOURCE);
                continue;
            }

            // Opening the source or loading a previous page can also leave a
            // reservation pending. Flush before waiting outside the connector.
            if (isWaitingForMemory()) {
                beforeWait.run();
                waitForMemory();
                continue;
            }

            // Wait for sink capacity before reading another page, after connector and
            // pending-memory checks so an overcommitted pool reports SOURCE/MEMORY first.
            awaitCapacity.run();
            if (context.pauseIfOverBudget(beforeWait)) {
                continue;
            }
            if (pageSource.isFinished() || !pageSource.isBlocked().isDone() || isWaitingForMemory()) {
                continue;
            }

            SourcePage page = callConnector(pageSource::getNextSourcePage, beforeWait);
            if (page != null) {
                processedPositions += page.getPositionCount();
                if (page.getPositionCount() > 0) {
                    return page;
                }
            }
            context.checkpoint();
        }
        return null;
    }

    long activeBytes(SourcePage page, long retainedBytes)
    {
        if (!(pageSource instanceof ConnectorPageSource.WithPageMemory source)) {
            return retainedBytes;
        }
        long covered = source.coveredBytes(pageSourceMemory, page);
        if (covered == 0) {
            return retainedBytes;
        }
        checkState(covered > 0 && covered <= retainedBytes && covered <= pageSourceMemory.memory.getBytes(),
                "Invalid connector coverage of %s bytes for a %s-byte page",
                covered,
                retainedBytes);
        return retainedBytes - covered;
    }

    /**
     * Calls the connector on the driver thread, where a cooperating connector
     * can wait for memory before it allocates a read. The connector may wrap
     * the stop or failure of that wait in its own exception, or keep it, so
     * unwind with the original either way.
     */
    public <T> T callConnector(Supplier<T> call)
    {
        return callConnector(call, () -> {});
    }

    private <T> T callConnector(Supplier<T> call, Runnable beforeWait)
    {
        checkState(pageSourceMemory.caller == null, "Connector calls cannot nest");
        pageSourceMemory.caller = Thread.currentThread();
        pageSourceMemory.beforeWait = beforeWait;
        T result;
        try {
            result = call.get();
        }
        catch (RuntimeException | Error failure) {
            pageSourceMemory.rethrowWaitFailure(failure);
            throw failure;
        }
        finally {
            pageSourceMemory.caller = null;
            pageSourceMemory.beforeWait = () -> {};
        }
        pageSourceMemory.rethrowWaitFailure(null);
        return result;
    }

    /**
     * Identifies this scan in source page validation failures.
     */
    public String debugContext()
    {
        return "%s(%s); taskId=%s; operatorId=%s".formatted(
                context.operatorType(),
                scan.table(),
                context.taskId(),
                context.operatorId());
    }

    /**
     * Records the connector's input since the last call, including the
     * blocks loaded since the last read.
     */
    public void recordInput()
    {
        long endPhysicalBytes = pageSource.getCompletedBytes();
        long endPhysicalPositions = pageSource.getCompletedPositions().orElse(processedPositions);
        long endReadTimeNanos = pageSource.getReadTimeNanos();
        context.recordPhysicalInputWithTiming(
                endPhysicalBytes - physicalBytes,
                endPhysicalPositions - physicalPositions,
                endReadTimeNanos - readTimeNanos);
        physicalBytes = endPhysicalBytes;
        physicalPositions = endPhysicalPositions;
        readTimeNanos = endReadTimeNanos;
        context.setLatestConnectorMetrics(pageSource.getMetrics());
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(scan::release);
            if (pageSource != null) {
                closer.register(this::closePageSource);
            }
        }
    }

    private void closePageSource()
    {
        ConnectorPageSource source = pageSource;
        try (source) {
            // the scan may have stopped after a consumer loaded lazy blocks
            recordInput();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        context.setLatestConnectorMetrics(source.getMetrics());
    }

    /**
     * Reports the connector's memory without waiting. The connector can wait
     * for memory only inside {@link #callConnector}, where the driver can
     * unwind a stop that the connector wraps or keeps.
     */
    boolean isWaitingForMemory()
    {
        return pageSourceMemory.blockedFuture().state() != Future.State.SUCCESS || context.isWaitingForMemory();
    }

    void waitForMemory()
    {
        ListenableFuture<Void> pageSourceBlocked = pageSourceMemory.blockedFuture();
        if (pageSourceBlocked.state() != Future.State.SUCCESS) {
            context.waitForMemory(pageSourceBlocked);
        }
        context.waitForMemory();
    }

    // A stock connector waits for memory through this context, inside a connector call. A stop
    // or failure of that wait throws through the connector, which may wrap or swallow it, so
    // rethrowWaitFailure() restores the original and the driver unwinds as it asked.
    private final class PageSourceMemory
            implements MemoryContext
    {
        private final LocalMemoryContext memory;
        private volatile ListenableFuture<Void> blocked = NOT_BLOCKED;
        // Only the driver thread writes it. A connector thread reads it to learn
        // it is not the caller, so it never waits.
        @Nullable
        private volatile Thread caller;
        private Runnable beforeWait = () -> {};
        // the first stop or failure of a wait during the current call
        @Nullable
        private RuntimeException waitFailure;

        private PageSourceMemory(LocalMemoryContext memory)
        {
            this.memory = requireNonNull(memory, "memory is null");
        }

        private ListenableFuture<Void> blockedFuture()
        {
            ListenableFuture<Void> current = blocked;
            return current.state() == Future.State.SUCCESS ? NOT_BLOCKED : current;
        }

        @Override
        public void setBytes(long currentBytes)
        {
            ListenableFuture<Void> future = memory.setBytes(currentBytes);
            if (future.state() != Future.State.SUCCESS) {
                blocked = future;
            }
        }

        @Override
        public void waitForMemory()
        {
            if (Thread.currentThread() != caller) {
                return;
            }
            try {
                // a read of the next page publishes the rows already delivered
                if (TableScanReader.this.isWaitingForMemory()) {
                    beforeWait.run();
                }
                TableScanReader.this.waitForMemory();
            }
            catch (RuntimeException failure) {
                if (waitFailure == null) {
                    waitFailure = failure;
                }
                throw failure;
            }
        }

        /**
         * After a wait failed, throw its stop or failure unless the connector
         * failed separately. Cleanup failures the connector attached to its
         * wrappers move to the original, so they still fail the driver.
         */
        private void rethrowWaitFailure(@Nullable Throwable failure)
        {
            RuntimeException original = waitFailure;
            waitFailure = null;
            if (original == null) {
                return;
            }
            if (failure != null) {
                List<Throwable> chain = getCausalChain(failure);
                int wrappers = chain.indexOf(original);
                if (wrappers < 0) {
                    return;
                }
                for (Throwable wrapper : chain.subList(0, wrappers)) {
                    for (Throwable suppressed : wrapper.getSuppressed()) {
                        if (suppressed != original) {
                            original.addSuppressed(suppressed);
                        }
                    }
                }
            }
            throw original;
        }
    }
}
