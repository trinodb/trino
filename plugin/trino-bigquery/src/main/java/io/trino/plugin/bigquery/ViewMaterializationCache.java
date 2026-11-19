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
package io.trino.plugin.bigquery;

import com.google.cloud.BaseServiceException;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.common.cache.CacheBuilder;
import com.google.inject.Inject;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.cache.NonEvictableCache;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;

import java.util.Optional;
import java.util.function.Supplier;

import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.plugin.bigquery.BigQueryUtil.convertToBigQueryException;
import static java.lang.String.format;
import static java.time.temporal.ChronoUnit.SECONDS;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;

public class ViewMaterializationCache
{
    private static final Logger log = Logger.get(ViewMaterializationCache.class);

    public static final String TEMP_TABLE_PREFIX = "_pbc_";

    private final NonEvictableCache<String, TableInfo> destinationTableCache;
    private final Optional<String> viewMaterializationProject;
    private final Optional<String> viewMaterializationDataset;

    @Inject
    public ViewMaterializationCache(BigQueryConfig config)
    {
        this.destinationTableCache = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .expireAfterWrite(config.getViewsCacheTtl().toJavaTime())
                        .maximumSize(1000));
        this.viewMaterializationProject = config.getViewMaterializationProject();
        this.viewMaterializationDataset = config.getViewMaterializationDataset();
    }

    public TableInfo getCachedTable(BigQueryClient client, String query, Duration viewExpiration, TableId tableId)
    {
        return uncheckedCacheGet(destinationTableCache, query, new DestinationTableBuilder(client, viewExpiration, query, buildDestinationTable(tableId)));
    }

    private TableId buildDestinationTable(TableId remoteTableId)
    {
        String project = viewMaterializationProject.orElseGet(remoteTableId::getProject);
        String dataset = viewMaterializationDataset.orElseGet(remoteTableId::getDataset);

        String name = format("%s%s", TEMP_TABLE_PREFIX, randomUUID().toString().toLowerCase(ENGLISH).replace("-", ""));
        return TableId.of(project, dataset, name);
    }

    public static class DestinationTableBuilder
            implements Supplier<TableInfo>
    {
        // jobBackendError is reported in the job status, so the client library does not retry it.
        // Retrying is safe because a failed query job does not write to the destination table
        private static final RetryPolicy<Job> JOB_RETRY_POLICY = RetryPolicy.<Job>builder()
                .withMaxRetries(3)
                .withBackoff(1, 10, SECONDS)
                .onRetry(event -> log.debug("View materialization job failed with a transient backend error, retrying: %s", event.getLastException()))
                .handleIf(throwable -> throwable instanceof BigQueryException exception && "jobBackendError".equals(exception.getReason()))
                .build();

        private final BigQueryClient bigQueryClient;
        private final Duration viewExpiration;
        private final String query;
        private final TableId destinationTable;

        DestinationTableBuilder(BigQueryClient bigQueryClient, Duration viewExpiration, String query, TableId destinationTable)
        {
            this.bigQueryClient = requireNonNull(bigQueryClient, "bigQueryClient is null");
            this.viewExpiration = requireNonNull(viewExpiration, "viewExpiration is null");
            this.query = requireNonNull(query, "query is null");
            this.destinationTable = requireNonNull(destinationTable, "destinationTable is null");
        }

        @Override
        public TableInfo get()
        {
            return createTableFromQuery();
        }

        private TableInfo createTableFromQuery()
        {
            log.debug("destinationTable is %s", destinationTable);
            JobInfo jobInfo = JobInfo.of(
                    QueryJobConfiguration
                            .newBuilder(query)
                            .setDestinationTable(destinationTable)
                            .build());
            log.debug("running query %s", jobInfo);
            Job job = Failsafe.with(JOB_RETRY_POLICY).get(() -> runQueryJob(jobInfo));
            log.debug("job has finished. %s", job);
            // add expiration time to the table
            TableInfo createdTable = bigQueryClient.getTable(destinationTable)
                    .orElseThrow(() -> new TableNotFoundException(new SchemaTableName(destinationTable.getDataset(), destinationTable.getTable())));
            long expirationTimeMillis = createdTable.getCreationTime() + viewExpiration.toMillis();
            Table updatedTable = bigQueryClient.update(createdTable.toBuilder()
                    .setExpirationTime(expirationTimeMillis)
                    .build());
            return updatedTable;
        }

        private Job runQueryJob(JobInfo jobInfo)
        {
            Job job = waitForJob(bigQueryClient.create(jobInfo));
            if (job.getStatus().getError() != null) {
                throw convertToBigQueryException(job.getStatus().getError());
            }
            return job;
        }

        private Job waitForJob(Job job)
        {
            try {
                return job.waitFor();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new BigQueryException(BaseServiceException.UNKNOWN_CODE, format("Job %s has been interrupted", job.getJobId()), e);
            }
        }
    }
}
