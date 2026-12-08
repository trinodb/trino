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
package io.trino.plugin.jdbc;

import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static java.lang.System.nanoTime;
import static java.lang.Thread.currentThread;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.supplyAsync;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class JdbcPageSource
        implements ConnectorPageSource
{
    private static final Logger log = Logger.get(JdbcPageSource.class);
    private static final CompletableFuture<ResultSet> UNINITIALIZED_RESULT_SET_FUTURE = CompletableFuture.completedFuture(null);
    private static final Duration CANCEL_TIMEOUT = new Duration(10, SECONDS);

    private final List<JdbcColumnHandle> columnHandles;
    private final ReadFunction[] readFunctions;
    private final BooleanReadFunction[] booleanReadFunctions;
    private final DoubleReadFunction[] doubleReadFunctions;
    private final LongReadFunction[] longReadFunctions;
    private final SliceReadFunction[] sliceReadFunctions;
    private final ObjectReadFunction[] objectReadFunctions;

    private final JdbcClient jdbcClient;
    private final ExecutorService executor;
    private final Connection connection;
    private final PreparedStatement statement;
    private final AtomicLong readTimeNanos = new AtomicLong(0);
    private final PageBuilder pageBuilder;
    private final MemoryContext memoryContext;
    // close() can run on a different thread, so isQueryRunning() must see the latest values
    private volatile CompletableFuture<ResultSet> resultSetFuture;
    @Nullable
    private ResultSet resultSet;
    private volatile boolean finished;
    private volatile boolean executionFailed;
    private boolean closed;
    private long completedPositions;

    public JdbcPageSource(JdbcClient jdbcClient, ExecutorService executor, ConnectorSession session, JdbcSplit split, BaseJdbcConnectorTableHandle table, List<JdbcColumnHandle> columnHandles, MemoryContext memoryContext)
    {
        this(jdbcClient, executor, session, split, table, columnHandles, TupleDomain.all(), memoryContext);
    }

    JdbcPageSource(JdbcClient jdbcClient, ExecutorService executor, ConnectorSession session, JdbcSplit split, BaseJdbcConnectorTableHandle table, List<JdbcColumnHandle> columnHandles, TupleDomain<JdbcColumnHandle> dynamicFilter, MemoryContext memoryContext)
    {
        this.jdbcClient = requireNonNull(jdbcClient, "jdbcClient is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.columnHandles = ImmutableList.copyOf(columnHandles);
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");

        pageBuilder = new PageBuilder(columnHandles.stream()
                .map(JdbcColumnHandle::getColumnType)
                .collect(toImmutableList()));
        // Report before the connection is opened, so that exceeding the memory limit leaks no resources
        updateMemoryUsage();

        readFunctions = new ReadFunction[columnHandles.size()];
        booleanReadFunctions = new BooleanReadFunction[columnHandles.size()];
        doubleReadFunctions = new DoubleReadFunction[columnHandles.size()];
        longReadFunctions = new LongReadFunction[columnHandles.size()];
        sliceReadFunctions = new SliceReadFunction[columnHandles.size()];
        objectReadFunctions = new ObjectReadFunction[columnHandles.size()];

        try {
            if (table instanceof JdbcProcedureHandle procedureHandle) {
                connection = jdbcClient.getConnection(session, split, procedureHandle);
            }
            else {
                connection = jdbcClient.getConnection(session, split, (JdbcTableHandle) table);
            }

            Map<JdbcColumnHandle, ColumnMapping> columnMappings = new HashMap<>();
            for (int i = 0; i < this.columnHandles.size(); i++) {
                JdbcColumnHandle columnHandle = columnHandles.get(i);
                ColumnMapping columnMapping = getColumnMapping(session, columnHandle);
                columnMappings.put(columnHandle, columnMapping);
                Class<?> javaType = columnMapping.getType().getJavaType();
                ReadFunction readFunction = columnMapping.getReadFunction();
                readFunctions[i] = readFunction;

                if (javaType == boolean.class) {
                    booleanReadFunctions[i] = (BooleanReadFunction) readFunction;
                }
                else if (javaType == double.class) {
                    doubleReadFunctions[i] = (DoubleReadFunction) readFunction;
                }
                else if (javaType == long.class) {
                    longReadFunctions[i] = (LongReadFunction) readFunction;
                }
                else if (javaType == Slice.class) {
                    sliceReadFunctions[i] = (SliceReadFunction) readFunction;
                }
                else {
                    objectReadFunctions[i] = (ObjectReadFunction) readFunction;
                }
            }

            if (table instanceof JdbcProcedureHandle procedureHandle) {
                statement = jdbcClient.buildProcedure(session, connection, split, procedureHandle);
            }
            else {
                // Approximate only the dynamic filter. The table constraint may already be enforced.
                TupleDomain<JdbcColumnHandle> pushedDown = dynamicFilter.transformDomains((column, domain) ->
                        columnMappings.computeIfAbsent(column, key -> getColumnMapping(session, key))
                                .getPredicatePushdownController().apply(session, domain).getPushedDown());
                statement = jdbcClient.buildSql(
                        session,
                        connection,
                        split,
                        ((JdbcTableHandle) table).intersectedWithConstraint(pushedDown.transformKeys(ColumnHandle.class::cast)),
                        columnHandles);
            }
            resultSetFuture = UNINITIALIZED_RESULT_SET_FUTURE;
        }
        catch (SQLException | RuntimeException e) {
            throw handleSqlException(e);
        }
    }

    private ColumnMapping getColumnMapping(ConnectorSession session, JdbcColumnHandle column)
    {
        ColumnMapping mapping = jdbcClient.toColumnMapping(session, connection, column.getJdbcTypeHandle())
                .orElseThrow(() -> new VerifyException("Column %s has unsupported type %s".formatted(column.getColumnName(), column.getJdbcTypeHandle())));
        verify(column.getColumnType().equals(mapping.getType()),
                "Type mismatch: column handle has type %s but %s is mapped to %s",
                column.getColumnType(),
                column.getJdbcTypeHandle(),
                mapping.getType());
        return mapping;
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos.get();
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        verify(pageBuilder.isEmpty(), "Expected pageBuilder to be empty");
        if (finished) {
            return null;
        }
        try {
            if (resultSetFuture == UNINITIALIZED_RESULT_SET_FUTURE && resultSet == null) {
                checkState(!closed, "page source is closed");
                resultSetFuture = supplyAsync(() -> {
                    long start = nanoTime();
                    try {
                        log.debug("Executing: %s", statement);
                        return statement.executeQuery();
                    }
                    catch (SQLException e) {
                        executionFailed = true;
                        throw handleSqlException(e);
                    }
                    finally {
                        readTimeNanos.addAndGet(nanoTime() - start);
                    }
                }, executor);
            }
            if (resultSet == null) {
                if (!resultSetFuture.isDone()) {
                    return null;
                }
                resultSet = requireNonNull(getFutureValue(resultSetFuture), "resultSet is null");
            }

            checkState(!closed, "page source is closed");
            while (!pageBuilder.isFull() && resultSet.next()) {
                pageBuilder.declarePosition();
                completedPositions++;
                for (int i = 0; i < columnHandles.size(); i++) {
                    BlockBuilder output = pageBuilder.getBlockBuilder(i);
                    Type type = columnHandles.get(i).getColumnType();
                    if (readFunctions[i].isNull(resultSet, i + 1)) {
                        output.appendNull();
                    }
                    else if (booleanReadFunctions[i] != null) {
                        type.writeBoolean(output, booleanReadFunctions[i].readBoolean(resultSet, i + 1));
                    }
                    else if (doubleReadFunctions[i] != null) {
                        type.writeDouble(output, doubleReadFunctions[i].readDouble(resultSet, i + 1));
                    }
                    else if (longReadFunctions[i] != null) {
                        type.writeLong(output, longReadFunctions[i].readLong(resultSet, i + 1));
                    }
                    else if (sliceReadFunctions[i] != null) {
                        type.writeSlice(output, sliceReadFunctions[i].readSlice(resultSet, i + 1));
                    }
                    else {
                        type.writeObject(output, objectReadFunctions[i].readObject(resultSet, i + 1));
                    }
                }
            }

            if (!pageBuilder.isFull()) {
                finished = true;
            }
        }
        catch (SQLException | RuntimeException e) {
            throw handleSqlException(e);
        }

        Page page = pageBuilder.build();
        pageBuilder.reset();
        updateMemoryUsage();
        return SourcePage.create(page);
    }

    @Override
    public long getCompletedBytes()
    {
        return 0;
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return OptionalLong.of(completedPositions);
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return resultSetFuture;
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;

        // use try with resources to close everything properly
        try (Connection connection = this.connection;
                Statement statement = this.statement;
                ResultSet resultSet = this.resultSet) {
            if (statement != null && isQueryRunning()) {
                cancel(statement);
            }
            if (connection != null && resultSet != null) {
                jdbcClient.abortReadConnection(connection, resultSet);
                resultSetFuture.cancel(true);
            }
            else if (connection != null && resultSetFuture != null && !resultSetFuture.isDone()) {
                // Query is still executing. Closing the statement would wait on a driver lock held by the blocked reader.
                connection.abort(directExecutor());
            }
        }
        catch (SQLException | RuntimeException e) {
            // ignore exception from close
        }
        resultSet = null;
    }

    private boolean isQueryRunning()
    {
        // Some drivers send a cancel request to the server even when no query is running, which adds load on the server
        return !finished &&
                !executionFailed &&
                resultSetFuture != UNINITIALIZED_RESULT_SET_FUTURE &&
                !resultSetFuture.isCompletedExceptionally();
    }

    private void updateMemoryUsage()
    {
        memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
    }

    private static void cancel(Statement statement)
    {
        // Trying to cancel running statement as close() may not do it.
        // Some drivers cancel by sending a request to the server and waiting for its response, which never arrives
        // from an unresponsive server. close() runs on engine threads that must not block forever, so the wait is bounded.
        // The cancel runs on a virtual thread, because interrupting it closes a socket it is blocked on, which a platform thread ignores.
        FutureTask<Void> cancellation = new FutureTask<>(() -> {
            statement.cancel();
            return null;
        });
        Thread.ofVirtual().name("jdbc-statement-cancel").start(cancellation);
        try {
            cancellation.get(CANCEL_TIMEOUT.toMillis(), MILLISECONDS);
        }
        catch (ExecutionException e) {
            throwIfUnchecked(e.getCause());
            // statement already closed or cancel is not supported
        }
        catch (TimeoutException _) {
            log.warn("Statement cancel did not complete within %s, interrupting it", CANCEL_TIMEOUT);
        }
        catch (InterruptedException _) {
            currentThread().interrupt();
        }
        finally {
            // No-op if the cancel has completed
            cancellation.cancel(true);
        }
    }

    private RuntimeException handleSqlException(Exception e)
    {
        try {
            close();
        }
        catch (Exception closeException) {
            // Self-suppression not permitted
            if (e != closeException) {
                e.addSuppressed(closeException);
            }
        }
        return new TrinoException(JDBC_ERROR, e);
    }
}
