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
package io.trino.plugin.deltalake;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinRatio;
import io.airlift.units.Ratio;
import io.trino.plugin.hive.HiveCompressionOption;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.hive.util.TestHiveUtil.nonDefaultTimeZone;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestDeltaLakeConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(DeltaLakeConfig.class)
                .setMetadataCacheTtl(new Duration(30, TimeUnit.MINUTES))
                .setMetadataCacheMaxRetainedSize(DeltaLakeConfig.DEFAULT_METADATA_CACHE_MAX_RETAINED_SIZE)
                .setTableStatisticsCacheTtl(new Duration(1, HOURS))
                .setTableStatisticsCacheMaxRetainedSize(DataSize.of(128, MEGABYTE))
                .setTransactionLogMaxCachedFileSize(DeltaLakeConfig.DEFAULT_TRANSACTION_LOG_MAX_CACHED_SIZE)
                .setDomainCompactionThreshold(1000)
                .setMaxSplitsPerSecond(Integer.MAX_VALUE)
                .setMaxOutstandingSplits(1_000)
                .setMaxSplitSize(DataSize.of(128, DataSize.Unit.MEGABYTE))
                .setMinimumAssignedSplitWeight(Ratio.of(0.05))
                .setMaxPartitionsPerWriter(100)
                .setS3TransactionLogConditionalWritesEnabled(true)
                .setUnsafeWritesEnabled(false)
                .setDefaultCheckpointWritingInterval(10)
                .setCheckpointRowStatisticsWritingEnabled(true)
                .setVacuumMinRetention(new Duration(7, DAYS))
                .setHiveCatalogName(null)
                .setDynamicFilteringWaitTimeout(new Duration(0, SECONDS))
                .setTableStatisticsEnabled(true)
                .setExtendedStatisticsEnabled(true)
                .setCollectExtendedStatisticsOnWrite(true)
                .setCompressionCodec(HiveCompressionOption.ZSTD)
                .setDeleteSchemaLocationsFallback(false)
                .setParquetTimeZone(TimeZone.getDefault().getID())
                .setPerTransactionMetastoreCacheMaximumSize(1000)
                .setStoreTableMetadataEnabled(false)
                .setStoreTableMetadataThreads("5")
                .setStoreTableMetadataInterval(new Duration(1, SECONDS))
                .setTargetMaxFileSize(DataSize.of(1, GIGABYTE))
                .setIdleWriterMinFileSize(DataSize.of(16, MEGABYTE))
                .setUniqueTableLocation(true)
                .setRegisterTableProcedureEnabled(false)
                .setProjectionPushdownEnabled(true)
                .setQueryPartitionFilterRequired(false)
                .setDeletionVectorsEnabled(false)
                .setObjectStoreLayoutEnabled(false)
                .setDeltaLogBlobCacheDisabled(false)
                .setMetadataParallelism(8)
                .setMetadataVirtualThreadsEnabled(true)
                .setCheckpointProcessingParallelism(4)
                .setLoadMetadataFromChecksumFile(true)
                .setCheckpointSidecarMaxEntries(50_000)
                .setCheckpointSidecarSortByPartitionEnabled(false));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("delta.metadata.cache-ttl", "10m")
                .put("delta.metadata.cache-max-retained-size", "1GB")
                .put("delta.table-statistics.cache-ttl", "15m")
                .put("delta.table-statistics.cache-max-retained-size", "256MB")
                .put("delta.transaction-log.max-cached-file-size", "1MB")
                .put("delta.domain-compaction-threshold", "500")
                .put("delta.max-outstanding-splits", "200")
                .put("delta.max-splits-per-second", "10")
                .put("delta.max-split-size", "10 MB")
                .put("delta.minimum-assigned-split-weight", "0.01")
                .put("delta.max-partitions-per-writer", "200")
                .put("delta.s3.transaction-log-conditional-writes.enabled", "false")
                .put("delta.enable-non-concurrent-writes", "true")
                .put("delta.default-checkpoint-writing-interval", "15")
                .put("delta.checkpoint-row-statistics-writing.enabled", "false")
                .put("delta.vacuum.min-retention", "13h")
                .put("delta.hive-catalog-name", "hive")
                .put("delta.dynamic-filtering.wait-timeout", "30m")
                .put("delta.table-statistics-enabled", "false")
                .put("delta.extended-statistics.enabled", "false")
                .put("delta.extended-statistics.collect-on-write", "false")
                .put("delta.compression-codec", "GZIP")
                .put("delta.per-transaction-metastore-cache-maximum-size", "500")
                .put("delta.delete-schema-locations-fallback", "true")
                .put("delta.metastore.store-table-metadata", "true")
                .put("delta.metastore.store-table-metadata-threads", "1")
                .put("delta.metastore.store-table-metadata-interval", "30m")
                .put("delta.parquet.time-zone", nonDefaultTimeZone().getID())
                .put("delta.target-max-file-size", "2 GB")
                .put("delta.idle-writer-min-file-size", "1MB")
                .put("delta.unique-table-location", "false")
                .put("delta.register-table-procedure.enabled", "true")
                .put("delta.projection-pushdown-enabled", "false")
                .put("delta.query-partition-filter-required", "true")
                .put("delta.deletion-vectors-enabled", "true")
                .put("delta.object-store-layout.enabled", "true")
                .put("delta.fs.cache.disable-transaction-log-caching", "true")
                .put("delta.metadata.parallelism", "10")
                .put("delta.metadata.virtual-threads-enabled", "false")
                .put("delta.checkpoint-processing.parallelism", "8")
                .put("delta.load-metadata-from-checksum-file", "false")
                .put("delta.checkpoint-sidecar-max-entries", "1000")
                .put("delta.checkpoint-sidecar-sort-by-partition.enabled", "true")
                .buildOrThrow();

        DeltaLakeConfig expected = new DeltaLakeConfig()
                .setMetadataCacheTtl(new Duration(10, TimeUnit.MINUTES))
                .setMetadataCacheMaxRetainedSize(DataSize.of(1, GIGABYTE))
                .setTableStatisticsCacheTtl(new Duration(15, MINUTES))
                .setTableStatisticsCacheMaxRetainedSize(DataSize.of(256, MEGABYTE))
                .setTransactionLogMaxCachedFileSize(DataSize.of(1, MEGABYTE))
                .setDomainCompactionThreshold(500)
                .setMaxOutstandingSplits(200)
                .setMaxSplitsPerSecond(10)
                .setMaxSplitSize(DataSize.of(10, DataSize.Unit.MEGABYTE))
                .setMinimumAssignedSplitWeight(Ratio.of(0.01))
                .setMaxPartitionsPerWriter(200)
                .setS3TransactionLogConditionalWritesEnabled(false)
                .setUnsafeWritesEnabled(true)
                .setDefaultCheckpointWritingInterval(15)
                .setCheckpointRowStatisticsWritingEnabled(false)
                .setVacuumMinRetention(new Duration(13, HOURS))
                .setHiveCatalogName("hive")
                .setDynamicFilteringWaitTimeout(new Duration(30, MINUTES))
                .setTableStatisticsEnabled(false)
                .setExtendedStatisticsEnabled(false)
                .setCollectExtendedStatisticsOnWrite(false)
                .setCompressionCodec(HiveCompressionOption.GZIP)
                .setDeleteSchemaLocationsFallback(true)
                .setParquetTimeZone(nonDefaultTimeZone().getID())
                .setPerTransactionMetastoreCacheMaximumSize(500)
                .setStoreTableMetadataEnabled(true)
                .setStoreTableMetadataThreads("1")
                .setStoreTableMetadataInterval(new Duration(30, MINUTES))
                .setTargetMaxFileSize(DataSize.of(2, GIGABYTE))
                .setIdleWriterMinFileSize(DataSize.of(1, MEGABYTE))
                .setUniqueTableLocation(false)
                .setRegisterTableProcedureEnabled(true)
                .setProjectionPushdownEnabled(false)
                .setQueryPartitionFilterRequired(true)
                .setDeletionVectorsEnabled(true)
                .setObjectStoreLayoutEnabled(true)
                .setDeltaLogBlobCacheDisabled(true)
                .setMetadataParallelism(10)
                .setMetadataVirtualThreadsEnabled(false)
                .setCheckpointProcessingParallelism(8)
                .setLoadMetadataFromChecksumFile(false)
                .setCheckpointSidecarMaxEntries(1000)
                .setCheckpointSidecarSortByPartitionEnabled(true);

        assertFullMapping(properties, expected);
    }

    @Test
    public void testMinimumAssignedSplitWeightValidation()
    {
        assertValidates(new DeltaLakeConfig().setMinimumAssignedSplitWeight(Ratio.ONE));
        assertFailsValidation(
                new DeltaLakeConfig().setMinimumAssignedSplitWeight(Ratio.ZERO),
                "minimumAssignedSplitWeight",
                "must be greater than 0",
                MinRatio.class);
        assertFailsValidation(
                new DeltaLakeConfig().setMinimumAssignedSplitWeight(Ratio.of(1.1)),
                "minimumAssignedSplitWeight",
                "must be less than or equal to 1",
                MaxRatio.class);
    }
}
