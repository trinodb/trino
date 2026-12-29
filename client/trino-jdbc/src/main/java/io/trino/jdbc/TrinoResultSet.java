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
package io.trino.jdbc;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.client.Column;
import io.trino.client.QueryStatusInfo;
import io.trino.client.StatementClient;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static com.google.common.base.Verify.verify;
import static io.trino.client.CloseableLimitingIterator.limit;
import static io.trino.jdbc.ResultUtils.resultsException;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class TrinoResultSet
        extends AbstractTrinoResultSet
{
    private final Statement statement;
    private final StatementClient client;
    // all rows of the query, without the statement's row limit
    private final AsyncResultIterator queryRows;
    private final Optional<String> transactionId;
    private final String queryId;

    // written while holding the lock, but read without it, because every column access checks it
    private volatile boolean closed;
    @GuardedBy("this")
    private boolean closeStatementOnClose;

    static TrinoResultSet create(Statement statement, StatementClient client, Optional<String> transactionId, long maxRows, Consumer<QueryStats> progressCallback, WarningsManager warningsManager)
            throws SQLException
    {
        requireNonNull(client, "client is null");
        List<Column> columns = getColumns(client, progressCallback, warningsManager);
        // rows of updates are read fully to tell them apart from the update count, and the statement limits them
        long rowsLimit = client.currentStatusInfo().getUpdateType() == null ? maxRows : 0;
        AsyncResultIterator queryRows = new AsyncResultIterator(client, progressCallback, warningsManager, Optional.empty());
        return new TrinoResultSet(statement, client, columns, queryRows, transactionId, rowsLimit);
    }

    private TrinoResultSet(Statement statement, StatementClient client, List<Column> columns, AsyncResultIterator queryRows, Optional<String> transactionId, long maxRows)
            throws SQLException
    {
        super(Optional.of(requireNonNull(statement, "statement is null")), columns, limit(queryRows, maxRows));

        this.statement = statement;
        this.client = requireNonNull(client, "client is null");
        this.queryRows = queryRows;
        this.transactionId = requireNonNull(transactionId, "transactionId is null");

        this.queryId = client.currentStatusInfo().getId();
    }

    public String getQueryId()
    {
        return queryId;
    }

    boolean runsInTransaction(Optional<String> transactionId)
    {
        return this.transactionId.isPresent() && this.transactionId.equals(transactionId);
    }

    public QueryStats getStats()
    {
        return QueryStats.create(queryId, client.getStats());
    }

    void setCloseStatementOnClose()
            throws SQLException
    {
        boolean alreadyClosed;
        synchronized (this) {
            alreadyClosed = closed;
            if (!alreadyClosed) {
                closeStatementOnClose = true;
            }
        }
        if (alreadyClosed) {
            statement.close();
        }
    }

    @Override
    public void close()
            throws SQLException
    {
        boolean closeStatement;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            closeStatement = closeStatementOnClose;
        }

        super.close();
        client.close();
        if (closeStatement) {
            statement.close();
        }
    }

    // Closing a running query cancels it, so this reads and discards its remaining rows, and the query finishes instead
    void closeAfterDraining()
            throws SQLException
    {
        // the application closed the result set itself, which already decided the query's fate
        if (closed) {
            return;
        }
        // a result set stopped at the row limit has closed its client, so there is nothing to drain
        if (client.isRunning()) {
            try {
                while (queryRows.hasNext()) {
                    queryRows.next();
                }
            }
            catch (RuntimeException e) {
                if (closed) {
                    throw new SQLException("Query was canceled", e);
                }
                if (Thread.currentThread().isInterrupted()) {
                    close();
                    throw new SQLException("Interrupted", e);
                }
                // the query failed, which has already decided the transaction's state, and the next query reports it
            }
        }
        // cancel or close from another thread stops the statement, even before the server has canceled the query,
        // and even when the drain ended without noticing it
        if (closed) {
            throw new SQLException("Query was canceled");
        }
        close();
    }

    @Override
    public boolean isClosed()
            throws SQLException
    {
        return closed;
    }

    void partialCancel()
    {
        client.cancelLeafStage();
    }

    private static List<Column> getColumns(StatementClient client, Consumer<QueryStats> progressCallback, WarningsManager warningsManager)
            throws SQLException
    {
        while (client.isRunning()) {
            QueryStatusInfo results = client.currentStatusInfo();
            progressCallback.accept(QueryStats.create(results.getId(), results.getStats()));
            warningsManager.addWarnings(results.getWarnings());
            List<Column> columns = results.getColumns();
            if (columns != null) {
                return columns;
            }
            client.advance();
        }

        verify(client.isFinished());
        QueryStatusInfo results = client.finalStatusInfo();
        if (results.getError() == null) {
            throw new SQLException(format("Query has no columns (#%s)", results.getId()));
        }
        throw resultsException(results);
    }
}
