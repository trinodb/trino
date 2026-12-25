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
package io.trino.plugin.salesforce;

import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.plugin.salesforce.SalesforceClient.QueryPage;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_QUERY_TIMEOUT;
import static io.trino.plugin.salesforce.SalesforceTypeMapping.writeValue;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Reads the result of one SOQL query, one response of the REST API or one result page of a
/// Bulk API 2.0 job at a time. No more than that is held in memory.
public class SalesforcePageSource
        implements ConnectorPageSource
{
    private static final Logger log = Logger.get(SalesforcePageSource.class);

    private final SalesforceClient client;
    private final String soql;
    private final List<SalesforceColumnHandle> columns;
    private final List<String> fields;
    private final List<Type> types;
    private final boolean bulk;
    private final boolean globalAggregation;
    private final long timeoutNanos;
    private final long bulkPollMillis;
    private final int bulkResultsPageSize;
    private final long startNanos = System.nanoTime();

    private final boolean empty;

    private volatile String bulkJobId;
    private volatile boolean bulkJobComplete;
    private Optional<String> next = Optional.empty();
    private CompletableFuture<?> blocked = NOT_BLOCKED;
    private boolean finished;
    private long completedBytes;
    private long completedPositions;
    private long readTimeNanos;

    public SalesforcePageSource(
            SalesforceClient client,
            String soql,
            List<SalesforceColumnHandle> columns,
            boolean bulk,
            boolean globalAggregation,
            Duration queryTimeout,
            Duration bulkPollInterval,
            int bulkResultsPageSize)
    {
        this(client, soql, columns, bulk, globalAggregation, queryTimeout, bulkPollInterval, bulkResultsPageSize, false);
    }

    /// The page source of an aggregation without GROUP BY whose filter matches no record.
    /// It sends no request to Salesforce.
    public static SalesforcePageSource forEmptyAggregation(SalesforceClient client, List<SalesforceColumnHandle> columns)
    {
        return new SalesforcePageSource(client, "", columns, false, true, new Duration(1, MILLISECONDS), new Duration(1, MILLISECONDS), 1, true);
    }

    private SalesforcePageSource(
            SalesforceClient client,
            String soql,
            List<SalesforceColumnHandle> columns,
            boolean bulk,
            boolean globalAggregation,
            Duration queryTimeout,
            Duration bulkPollInterval,
            int bulkResultsPageSize,
            boolean empty)
    {
        this.empty = empty;
        this.client = requireNonNull(client, "client is null");
        this.soql = requireNonNull(soql, "soql is null");
        this.columns = requireNonNull(columns, "columns is null");
        this.fields = SalesforceQueryBuilder.fieldNames(columns);
        this.types = columns.stream().map(SalesforceColumnHandle::type).collect(toImmutableList());
        this.bulk = bulk;
        this.globalAggregation = globalAggregation;
        this.timeoutNanos = queryTimeout.roundTo(NANOSECONDS);
        this.bulkPollMillis = bulkPollInterval.toMillis();
        this.bulkResultsPageSize = bulkResultsPageSize;
    }

    /// The result of an aggregation without GROUP BY over no records
    static Page emptyAggregationPage(List<SalesforceColumnHandle> columns)
    {
        if (columns.isEmpty()) {
            return new Page(1);
        }
        PageBuilder builder = new PageBuilder(1, columns.stream().map(SalesforceColumnHandle::type).collect(toImmutableList()));
        builder.declarePosition();
        for (int i = 0; i < columns.size(); i++) {
            SalesforceColumnHandle column = columns.get(i);
            boolean count = column.aggregate().orElse("").startsWith("COUNT");
            writeValue(builder.getBlockBuilder(i), column.type(), column.name(), count ? "0" : null);
        }
        return builder.build();
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (finished) {
            return null;
        }
        blocked = NOT_BLOCKED;
        if (empty) {
            finished = true;
            completedPositions = 1;
            return SourcePage.create(emptyAggregationPage(columns));
        }
        if (System.nanoTime() - startNanos > timeoutNanos) {
            throw new TrinoException(SALESFORCE_QUERY_TIMEOUT, "Salesforce query exceeded salesforce.query-timeout");
        }

        long start = System.nanoTime();
        QueryPage page;
        try {
            if (bulk) {
                if (bulkJobId == null) {
                    bulkJobId = client.createBulkJob(soql);
                }
                if (!bulkJobComplete) {
                    bulkJobComplete = client.isBulkJobComplete(bulkJobId);
                    if (!bulkJobComplete) {
                        blocked = CompletableFuture.runAsync(() -> {}, CompletableFuture.delayedExecutor(bulkPollMillis, MILLISECONDS));
                        return null;
                    }
                }
                page = client.bulkResults(bulkJobId, next, bulkResultsPageSize, fields);
            }
            else {
                page = client.query(soql, next, fields);
            }
        }
        finally {
            readTimeNanos += System.nanoTime() - start;
        }

        next = page.next();
        finished = next.isEmpty();
        int positions = page.rows().size();
        completedPositions += positions;
        if (positions == 0) {
            if (finished && globalAggregation && completedPositions == 0) {
                completedPositions = 1;
                return SourcePage.create(emptyAggregationPage(columns));
            }
            return null;
        }
        if (columns.isEmpty()) {
            return SourcePage.create(positions);
        }

        PageBuilder builder = new PageBuilder(positions, types);
        for (String[] row : page.rows()) {
            builder.declarePosition();
            for (int i = 0; i < row.length; i++) {
                writeValue(builder.getBlockBuilder(i), types.get(i), fields.get(i), row[i]);
                if (row[i] != null) {
                    completedBytes += row[i].length();
                }
            }
        }
        return SourcePage.create(builder.build());
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return blocked;
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return OptionalLong.of(completedPositions);
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos;
    }

    /// Also runs when the query is cancelled. A Bulk API job is then aborted, and removed in any case.
    @Override
    public void close()
    {
        finished = true;
        String jobId = bulkJobId;
        if (jobId == null) {
            return;
        }
        bulkJobId = null;
        try {
            if (!bulkJobComplete) {
                client.abortBulkJob(jobId);
            }
            client.deleteBulkJob(jobId);
        }
        catch (RuntimeException e) {
            // Salesforce removes old jobs itself
            log.warn("Removing Salesforce Bulk API query job %s failed: %s", jobId, e.getMessage());
        }
    }
}
