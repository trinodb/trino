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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinRatio;
import io.airlift.units.Ratio;
import io.trino.plugin.hive.HiveCompressionOption;
import jakarta.validation.constraints.AssertFalse;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.parquet.writer.VariantShreddingMode.AUTO;
import static io.trino.parquet.writer.VariantShreddingMode.PRESERVE;
import static io.trino.plugin.hive.HiveCompressionOption.ZSTD;
import static io.trino.plugin.iceberg.CatalogType.GLUE;
import static io.trino.plugin.iceberg.CatalogType.HIVE_METASTORE;
import static io.trino.plugin.iceberg.IcebergFileFormat.ORC;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.NdvSketchAlgorithm.HLL;
import static io.trino.plugin.iceberg.NdvSketchAlgorithm.THETA;
import static io.trino.plugin.iceberg.ParquetFooterCacheType.MEMORY;
import static io.trino.plugin.iceberg.ParquetFooterCacheType.NONE;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestIcebergConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(IcebergConfig.class)
                .setFileFormat(PARQUET)
                .setCompressionCodec(ZSTD)
                .setMaxCommitRetry(null)
                .setDeleteAfterCommitEnabled(null)
                .setMaxPreviousVersions(null)
                .setUseFileSizeFromMetadata(true)
                .setMaxPartitionsPerWriter(100)
                .setUniqueTableLocation(true)
                .setCatalogType(HIVE_METASTORE)
                .setDynamicFilteringWaitTimeout(new Duration(1, SECONDS))
                .setTableStatisticsEnabled(true)
                .setTableStatisticsCacheTtl(new Duration(1, HOURS))
                .setTableStatisticsCacheMaxRetainedSize(DataSize.of(128, MEGABYTE))
                .setCollectExtendedStatisticsOnWrite(true)
                .setNdvSketchAlgorithm(THETA)
                .setProjectionPushdownEnabled(true)
                .setAggregationPushdownEnabled(true)
                .setHiveCatalogName(null)
                .setFormatVersion(2)
                .setExpireSnapshotsMinRetention(new Duration(7, DAYS))
                .setRemoveOrphanFilesMinRetention(new Duration(7, DAYS))
                .setDeleteSchemaLocationsFallback(false)
                .setTargetMaxFileSize(DataSize.of(1, GIGABYTE))
                .setIdleWriterMinFileSize(DataSize.of(16, MEGABYTE))
                .setMaxSplitSize(null)
                .setMinimumAssignedSplitWeight(Ratio.of(0.05))
                .setHideMaterializedViewStorageTable(true)
                .setMaterializedViewsStorageSchema(null)
                .setRegisterTableProcedureEnabled(false)
                .setAddFilesProcedureEnabled(false)
                .setSortedWritingEnabled(true)
                .setSortedWritingLocalStagingPath(null)
                .setQueryPartitionFilterRequired(false)
                .setQueryPartitionFilterRequiredSchemas(ImmutableSet.of())
                .setSplitManagerThreads(Integer.toString(Math.min(Runtime.getRuntime().availableProcessors() * 2, 32)))
                .setPlanningThreads(Integer.toString(Runtime.getRuntime().availableProcessors() * 2))
                .setFileDeleteThreads(Integer.toString(Runtime.getRuntime().availableProcessors() * 2))
                .setDeleteLoadingParallelism(Integer.toString(Runtime.getRuntime().availableProcessors() * 2))
                .setAllowedExtraProperties(ImmutableList.of())
                .setIncrementalRefreshEnabled(true)
                .setMetadataCacheEnabled(true)
                .setMaterializedViewRefreshMaxSnapshotsToExpire(200)
                .setMaterializedViewRefreshSnapshotRetentionPeriod(new Duration(4, HOURS))
                .setObjectStoreLayoutEnabled(false)
                .setMetadataParallelism(8)
                .setMetadataVirtualThreadsEnabled(true)
                .setBucketExecutionEnabled(true)
                .setParquetFooterCacheType(NONE)
                .setParquetFooterCacheMemoryMaxSize(DataSize.of(10, MEGABYTE))
                .setParquetPrefetchEnabled(false)
                .setParquetPrefetchMaxSize(DataSize.of(32, MEGABYTE))
                .setDomainCompactionThreshold(1000)
                .setParquetVariantShreddingMode(PRESERVE));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("iceberg.file-format", "ORC")
                .put("iceberg.compression-codec", "NONE")
                .put("iceberg.max-commit-retry", "100")
                .put("iceberg.delete-after-commit-enabled", "true")
                .put("iceberg.max-previous-versions", "10")
                .put("iceberg.use-file-size-from-metadata", "false")
                .put("iceberg.max-partitions-per-writer", "222")
                .put("iceberg.unique-table-location", "false")
                .put("iceberg.catalog.type", "GLUE")
                .put("iceberg.dynamic-filtering.wait-timeout", "1h")
                .put("iceberg.table-statistics-enabled", "false")
                .put("iceberg.table-statistics.cache-ttl", "10m")
                .put("iceberg.table-statistics.cache-max-retained-size", "64MB")
                .put("iceberg.extended-statistics.collect-on-write", "false")
                .put("iceberg.extended-statistics.ndv-sketch-algorithm", "HLL")
                .put("iceberg.projection-pushdown-enabled", "false")
                .put("iceberg.aggregation-pushdown-enabled", "false")
                .put("iceberg.hive-catalog-name", "hive")
                .put("iceberg.format-version", "1")
                .put("iceberg.expire-snapshots.min-retention", "13h")
                .put("iceberg.remove-orphan-files.min-retention", "14h")
                .put("iceberg.delete-schema-locations-fallback", "true")
                .put("iceberg.target-max-file-size", "1MB")
                .put("iceberg.idle-writer-min-file-size", "1MB")
                .put("iceberg.max-split-size", "256MB")
                .put("iceberg.minimum-assigned-split-weight", "0.01")
                .put("iceberg.materialized-views.hide-storage-table", "false")
                .put("iceberg.materialized-views.storage-schema", "mv_storage_schema")
                .put("iceberg.register-table-procedure.enabled", "true")
                .put("iceberg.add-files-procedure.enabled", "true")
                .put("iceberg.sorted-writing-enabled", "false")
                .put("iceberg.sorted-writing.local-staging-path", "/tmp/trino")
                .put("iceberg.query-partition-filter-required", "true")
                .put("iceberg.query-partition-filter-required-schemas", "bronze,silver")
                .put("iceberg.split-manager-threads", "42")
                .put("iceberg.planning-threads", "42")
                .put("iceberg.file-delete-threads", "42")
                .put("iceberg.delete-loading.parallelism", "42")
                .put("iceberg.allowed-extra-properties", "propX,propY")
                .put("iceberg.incremental-refresh-enabled", "false")
                .put("iceberg.materialized-views.refresh-max-snapshots-to-expire", "5")
                .put("iceberg.materialized-views.refresh-snapshot-retention-period", "1h")
                .put("iceberg.metadata-cache.enabled", "false")
                .put("iceberg.object-store-layout.enabled", "true")
                .put("iceberg.metadata.parallelism", "10")
                .put("iceberg.metadata.virtual-threads-enabled", "false")
                .put("iceberg.bucket-execution", "false")
                .put("iceberg.parquet-footer-cache.type", "MEMORY")
                .put("iceberg.parquet-footer-cache.memory.max-size", "42MB")
                .put("iceberg.parquet-prefetch.enabled", "true")
                .put("iceberg.parquet-prefetch.max-size", "64MB")
                .put("iceberg.domain-compaction-threshold", "10000")
                .put("iceberg.parquet-variant-shredding-mode", "AUTO")
                .buildOrThrow();

        IcebergConfig expected = new IcebergConfig()
                .setFileFormat(ORC)
                .setCompressionCodec(HiveCompressionOption.NONE)
                .setMaxCommitRetry(100)
                .setDeleteAfterCommitEnabled(true)
                .setMaxPreviousVersions(10)
                .setUseFileSizeFromMetadata(false)
                .setMaxPartitionsPerWriter(222)
                .setUniqueTableLocation(false)
                .setCatalogType(GLUE)
                .setDynamicFilteringWaitTimeout(Duration.valueOf("1h"))
                .setTableStatisticsEnabled(false)
                .setTableStatisticsCacheTtl(new Duration(10, MINUTES))
                .setTableStatisticsCacheMaxRetainedSize(DataSize.of(64, MEGABYTE))
                .setCollectExtendedStatisticsOnWrite(false)
                .setNdvSketchAlgorithm(HLL)
                .setProjectionPushdownEnabled(false)
                .setAggregationPushdownEnabled(false)
                .setHiveCatalogName("hive")
                .setFormatVersion(1)
                .setExpireSnapshotsMinRetention(new Duration(13, HOURS))
                .setRemoveOrphanFilesMinRetention(new Duration(14, HOURS))
                .setDeleteSchemaLocationsFallback(true)
                .setTargetMaxFileSize(DataSize.of(1, MEGABYTE))
                .setIdleWriterMinFileSize(DataSize.of(1, MEGABYTE))
                .setMaxSplitSize(DataSize.of(256, MEGABYTE))
                .setMinimumAssignedSplitWeight(Ratio.of(0.01))
                .setHideMaterializedViewStorageTable(false)
                .setMaterializedViewsStorageSchema("mv_storage_schema")
                .setRegisterTableProcedureEnabled(true)
                .setAddFilesProcedureEnabled(true)
                .setSortedWritingEnabled(false)
                .setSortedWritingLocalStagingPath("/tmp/trino")
                .setQueryPartitionFilterRequired(true)
                .setQueryPartitionFilterRequiredSchemas(ImmutableSet.of("bronze", "silver"))
                .setSplitManagerThreads("42")
                .setPlanningThreads("42")
                .setFileDeleteThreads("42")
                .setDeleteLoadingParallelism("42")
                .setAllowedExtraProperties(ImmutableList.of("propX", "propY"))
                .setIncrementalRefreshEnabled(false)
                .setMetadataCacheEnabled(false)
                .setMaterializedViewRefreshMaxSnapshotsToExpire(5)
                .setMaterializedViewRefreshSnapshotRetentionPeriod(new Duration(1, HOURS))
                .setObjectStoreLayoutEnabled(true)
                .setMetadataParallelism(10)
                .setMetadataVirtualThreadsEnabled(false)
                .setBucketExecutionEnabled(false)
                .setParquetFooterCacheType(MEMORY)
                .setParquetFooterCacheMemoryMaxSize(DataSize.of(42, MEGABYTE))
                .setParquetPrefetchEnabled(true)
                .setParquetPrefetchMaxSize(DataSize.of(64, MEGABYTE))
                .setDomainCompactionThreshold(10000)
                .setParquetVariantShreddingMode(AUTO);

        assertFullMapping(properties, expected);
    }

    @Test
    public void testValidation()
    {
        assertFailsValidation(
                new IcebergConfig()
                        .setHideMaterializedViewStorageTable(true)
                        .setMaterializedViewsStorageSchema("storage_schema"),
                "storageSchemaSetWhenHidingIsEnabled",
                "iceberg.materialized-views.storage-schema may only be set when iceberg.materialized-views.hide-storage-table is set to false",
                AssertFalse.class);

        assertFailsValidation(
                new IcebergConfig()
                        .setSortedWritingLocalStagingPath("s3://bucket/path"),
                "sortedWritingLocalStagingPathValid",
                "iceberg.sorted-writing.local-staging-path must not use any prefix other than file:// or local://",
                AssertTrue.class);

        assertValidates(new IcebergConfig().setMinimumAssignedSplitWeight(Ratio.ONE));
        assertFailsValidation(
                new IcebergConfig().setMinimumAssignedSplitWeight(Ratio.ZERO),
                "minimumAssignedSplitWeight",
                "must be greater than 0",
                MinRatio.class);
        assertFailsValidation(
                new IcebergConfig().setMinimumAssignedSplitWeight(Ratio.of(1.1)),
                "minimumAssignedSplitWeight",
                "must be less than or equal to 1",
                MaxRatio.class);
    }
}
