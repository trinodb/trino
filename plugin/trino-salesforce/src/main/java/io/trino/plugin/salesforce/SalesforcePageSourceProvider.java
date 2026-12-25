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

import com.google.inject.Inject;
import io.airlift.units.Duration;
import io.trino.plugin.salesforce.SalesforceConfig.QueryMode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.buildCountQuery;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.buildQuery;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;

public class SalesforcePageSourceProvider
        implements ConnectorPageSourceProvider
{
    private final SalesforceClient client;
    private final QueryMode queryMode;
    private final long bulkRowThreshold;
    private final Duration queryTimeout;
    private final Duration bulkPollInterval;
    private final int bulkResultsPageSize;

    @Inject
    public SalesforcePageSourceProvider(SalesforceClient client, SalesforceConfig config)
    {
        this.client = requireNonNull(client, "client is null");
        this.queryMode = config.getQueryMode();
        this.bulkRowThreshold = config.getBulkRowThreshold();
        this.queryTimeout = config.getQueryTimeout();
        this.bulkPollInterval = config.getBulkPollInterval();
        this.bulkResultsPageSize = config.getBulkResultsPageSize();
    }

    @Override
    public ConnectorPageSource createPageSource(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorSplit split,
            ConnectorTableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter)
    {
        SalesforceTableHandle handle = (SalesforceTableHandle) table;
        List<SalesforceColumnHandle> salesforceColumns = columns.stream()
                .map(SalesforceColumnHandle.class::cast)
                .collect(toImmutableList());
        boolean globalAggregation = handle.groupBy().map(List::isEmpty).orElse(false);

        if (handle.constraint().isNone()) {
            if (globalAggregation) {
                return SalesforcePageSource.forEmptyAggregation(client, salesforceColumns);
            }
            return new EmptyPageSource();
        }

        client.checkApiAllowance();
        String soql = buildQuery(handle, salesforceColumns);
        boolean bulk = useBulk(handle, salesforceColumns, soql);
        if (!bulk && !client.fitsRestQuery(soql)) {
            throw new TrinoException(NOT_SUPPORTED, "The query on Salesforce object %s is too long for the REST API and cannot run with the Bulk API. Select fewer columns".formatted(handle.objectName()));
        }
        return new SalesforcePageSource(client, soql, salesforceColumns, bulk, globalAggregation, queryTimeout, bulkPollInterval, bulkResultsPageSize);
    }

    private boolean useBulk(SalesforceTableHandle handle, List<SalesforceColumnHandle> columns, String soql)
    {
        // The Bulk API has no aggregation and no compound fields, and sorting makes its jobs slow
        boolean supported = handle.groupBy().isEmpty() &&
                handle.sort().isEmpty() &&
                columns.stream().noneMatch(column -> column.fieldType().equals("address") || column.fieldType().equals("location"));
        if (!supported) {
            return false;
        }
        if (!client.fitsRestQuery(soql)) {
            return true;
        }
        return switch (queryMode) {
            case REST -> false;
            case BULK -> true;
            case AUTO -> exceedsBulkRowThreshold(handle);
        };
    }

    private boolean exceedsBulkRowThreshold(SalesforceTableHandle handle)
    {
        if (handle.limit().isPresent() && handle.limit().orElseThrow() <= bulkRowThreshold) {
            return false;
        }
        try {
            return client.count(buildCountQuery(handle)) > bulkRowThreshold;
        }
        catch (TrinoException e) {
            // The count is an optimization only. The scan reports what is wrong
            return false;
        }
    }
}
