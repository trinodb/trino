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
import com.google.common.collect.ImmutableSet;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.DefunctConfig;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinRatio;
import io.airlift.units.Ratio;
import io.trino.filesystem.Location;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.plugin.base.configuration.ThreadCountParser;
import io.trino.plugin.hive.HiveCompressionOption;
import jakarta.validation.constraints.AssertFalse;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.parquet.writer.VariantShreddingMode.PRESERVE;
import static io.trino.plugin.iceberg.CatalogType.HIVE_METASTORE;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.ParquetFooterCacheType.NONE;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.SECONDS;

@DefunctConfig({
        "iceberg.allow-legacy-snapshot-syntax",
        "iceberg.equality-deletes-blocks-hash-enabled",
        "iceberg.experimental.extended-statistics.enabled",
        "iceberg.extended-statistics.enabled",
        "iceberg.file-based-conflict-detection",
})
public class IcebergConfig
{
    public static final int FORMAT_VERSION_SUPPORT_MIN = 1;
    public static final int FORMAT_VERSION_SUPPORT_MAX = 3;
    public static final String COLLECT_EXTENDED_STATISTICS_ON_WRITE_DESCRIPTION = "Collect extended statistics during writes";
    public static final String EXPIRE_SNAPSHOTS_MIN_RETENTION = "iceberg.expire-snapshots.min-retention";
    public static final String REMOVE_ORPHAN_FILES_MIN_RETENTION = "iceberg.remove-orphan-files.min-retention";

    private IcebergFileFormat fileFormat = PARQUET;
    private HiveCompressionOption compressionCodec = HiveCompressionOption.ZSTD;
    private Optional<Integer> maxCommitRetry = Optional.empty();
    private Optional<Boolean> deleteAfterCommitEnabled = Optional.empty();
    private Optional<Integer> maxPreviousVersions = Optional.empty();
    private boolean useFileSizeFromMetadata = true;
    private int maxPartitionsPerWriter = 100;
    private boolean uniqueTableLocation = true;
    private CatalogType catalogType = HIVE_METASTORE;
    private Duration dynamicFilteringWaitTimeout = new Duration(1, SECONDS);
    private boolean tableStatisticsEnabled = true;
    private Duration tableStatisticsCacheTtl = new Duration(1, HOURS);
    private DataSize tableStatisticsCacheMaxRetainedSize = DataSize.of(128, MEGABYTE);
    private boolean collectExtendedStatisticsOnWrite = true;
    private NdvSketchAlgorithm ndvSketchAlgorithm = NdvSketchAlgorithm.THETA;
    private boolean projectionPushdownEnabled = true;
    private boolean aggregationPushdownEnabled = true;
    private boolean registerTableProcedureEnabled;
    private boolean addFilesProcedureEnabled;
    private Optional<String> hiveCatalogName = Optional.empty();
    private int formatVersion = 2;
    private Duration expireSnapshotsMinRetention = new Duration(7, DAYS);
    private Duration removeOrphanFilesMinRetention = new Duration(7, DAYS);
    private DataSize targetMaxFileSize = DataSize.of(1, GIGABYTE);
    private DataSize idleWriterMinFileSize = DataSize.of(16, MEGABYTE);
    private Optional<DataSize> maxSplitSize = Optional.empty();
    // This is meant to protect users who are misusing schema locations (by
    // putting schemas in locations with extraneous files), so default to false
    // to avoid deleting those files if Trino is unable to check.
    private boolean deleteSchemaLocationsFallback;
    private Ratio minimumAssignedSplitWeight = Ratio.of(0.05);
    private boolean hideMaterializedViewStorageTable = true;
    private Optional<String> materializedViewsStorageSchema = Optional.empty();
    private boolean sortedWritingEnabled = true;
    private Optional<String> sortedWritingLocalStagingPath = Optional.empty();
    private boolean queryPartitionFilterRequired;
    private Set<String> queryPartitionFilterRequiredSchemas = ImmutableSet.of();
    private int splitManagerThreads = Math.min(Runtime.getRuntime().availableProcessors() * 2, 32);
    private int planningThreads = Runtime.getRuntime().availableProcessors() * 2;
    private int fileDeleteThreads = Runtime.getRuntime().availableProcessors() * 2;
    private int deleteLoadingParallelism = Runtime.getRuntime().availableProcessors() * 2;
    private List<String> allowedExtraProperties = ImmutableList.of();
    private boolean incrementalRefreshEnabled = true;
    private int materializedViewRefreshMaxSnapshotsToExpire = 200;
    private Duration materializedViewRefreshSnapshotRetentionPeriod = new Duration(4, HOURS);
    private boolean metadataCacheEnabled = true;
    private boolean objectStoreLayoutEnabled;
    private int metadataParallelism = 8;
    private boolean metadataVirtualThreadsEnabled = true;
    private boolean bucketExecutionEnabled = true;
    private ParquetFooterCacheType parquetFooterCacheType = NONE;
    private DataSize parquetFooterCacheMemoryMaxSize = DataSize.of(10, MEGABYTE);
    private boolean parquetPrefetchEnabled;
    private DataSize parquetPrefetchMaxSize = DataSize.of(32, MEGABYTE);
    private int domainCompactionThreshold = 1000;
    private VariantShreddingMode parquetVariantShreddingMode = PRESERVE;

    public CatalogType getCatalogType()
    {
        return catalogType;
    }

    @Config("iceberg.catalog.type")
    public IcebergConfig setCatalogType(CatalogType catalogType)
    {
        this.catalogType = catalogType;
        return this;
    }

    @NotNull
    public IcebergFileFormat getFileFormat()
    {
        return fileFormat;
    }

    @Config("iceberg.file-format")
    public IcebergConfig setFileFormat(IcebergFileFormat fileFormat)
    {
        this.fileFormat = fileFormat;
        return this;
    }

    @NotNull
    public HiveCompressionOption getCompressionCodec()
    {
        return compressionCodec;
    }

    @Config("iceberg.compression-codec")
    public IcebergConfig setCompressionCodec(HiveCompressionOption compressionCodec)
    {
        this.compressionCodec = compressionCodec;
        return this;
    }

    public Optional<@Min(0) Integer> getMaxCommitRetry()
    {
        return maxCommitRetry;
    }

    @Config("iceberg.max-commit-retry")
    @ConfigDescription("Number of times to retry a commit before failing")
    public IcebergConfig setMaxCommitRetry(Integer maxCommitRetry)
    {
        this.maxCommitRetry = Optional.ofNullable(maxCommitRetry);
        return this;
    }

    public Optional<Boolean> isDeleteAfterCommitEnabled()
    {
        return deleteAfterCommitEnabled;
    }

    @Config("iceberg.delete-after-commit-enabled")
    @ConfigDescription("Whether to delete old tracked metadata files after each table commit")
    public IcebergConfig setDeleteAfterCommitEnabled(Boolean deleteAfterCommitEnabled)
    {
        this.deleteAfterCommitEnabled = Optional.ofNullable(deleteAfterCommitEnabled);
        return this;
    }

    public Optional<@Min(1) Integer> getMaxPreviousVersions()
    {
        return maxPreviousVersions;
    }

    @Config("iceberg.max-previous-versions")
    @ConfigDescription("The number of old metadata files to keep")
    public IcebergConfig setMaxPreviousVersions(Integer maxPreviousVersions)
    {
        this.maxPreviousVersions = Optional.ofNullable(maxPreviousVersions);
        return this;
    }

    @Deprecated
    public boolean isUseFileSizeFromMetadata()
    {
        return useFileSizeFromMetadata;
    }

    /**
     * Some Iceberg writers populate incorrect file sizes in the metadata. When
     * this property is set to false, Trino ignores the stored values and fetches
     * them with a getFileStatus call. This means an additional call per split,
     * so it is recommended for a Trino admin to fix the metadata, rather than
     * relying on this property for too long.
     */
    @Deprecated
    @Config("iceberg.use-file-size-from-metadata")
    public IcebergConfig setUseFileSizeFromMetadata(boolean useFileSizeFromMetadata)
    {
        this.useFileSizeFromMetadata = useFileSizeFromMetadata;
        return this;
    }

    @Min(1)
    public int getMaxPartitionsPerWriter()
    {
        return maxPartitionsPerWriter;
    }

    @Config("iceberg.max-partitions-per-writer")
    @ConfigDescription("Maximum number of partitions per writer")
    public IcebergConfig setMaxPartitionsPerWriter(int maxPartitionsPerWriter)
    {
        this.maxPartitionsPerWriter = maxPartitionsPerWriter;
        return this;
    }

    public boolean isUniqueTableLocation()
    {
        return uniqueTableLocation;
    }

    @Config("iceberg.unique-table-location")
    @ConfigDescription("Use randomized, unique table locations")
    public IcebergConfig setUniqueTableLocation(boolean uniqueTableLocation)
    {
        this.uniqueTableLocation = uniqueTableLocation;
        return this;
    }

    @NotNull
    public Duration getDynamicFilteringWaitTimeout()
    {
        return dynamicFilteringWaitTimeout;
    }

    @Config("iceberg.dynamic-filtering.wait-timeout")
    @ConfigDescription("Duration to wait for completion of dynamic filters during split generation")
    public IcebergConfig setDynamicFilteringWaitTimeout(Duration dynamicFilteringWaitTimeout)
    {
        this.dynamicFilteringWaitTimeout = dynamicFilteringWaitTimeout;
        return this;
    }

    public boolean isTableStatisticsEnabled()
    {
        return tableStatisticsEnabled;
    }

    // In case of some queries / tables, retrieving table statistics from Iceberg
    // can take 20+ seconds. This config allows the user / operator the option
    // to opt out of retrieving table statistics in those cases to speed up query planning.
    @Config("iceberg.table-statistics-enabled")
    @ConfigDescription("Enable use of table statistics")
    public IcebergConfig setTableStatisticsEnabled(boolean tableStatisticsEnabled)
    {
        this.tableStatisticsEnabled = tableStatisticsEnabled;
        return this;
    }

    @NotNull
    public Duration getTableStatisticsCacheTtl()
    {
        return tableStatisticsCacheTtl;
    }

    @Config("iceberg.table-statistics.cache-ttl")
    @ConfigDescription("Caching duration for table statistics computed from manifests and statistics files. 0s disables the cache")
    public IcebergConfig setTableStatisticsCacheTtl(Duration tableStatisticsCacheTtl)
    {
        this.tableStatisticsCacheTtl = tableStatisticsCacheTtl;
        return this;
    }

    @NotNull
    public DataSize getTableStatisticsCacheMaxRetainedSize()
    {
        return tableStatisticsCacheMaxRetainedSize;
    }

    @Config("iceberg.table-statistics.cache-max-retained-size")
    @ConfigDescription("Maximum retained size of table statistics stored in cache")
    public IcebergConfig setTableStatisticsCacheMaxRetainedSize(DataSize tableStatisticsCacheMaxRetainedSize)
    {
        this.tableStatisticsCacheMaxRetainedSize = tableStatisticsCacheMaxRetainedSize;
        return this;
    }

    public boolean isCollectExtendedStatisticsOnWrite()
    {
        return collectExtendedStatisticsOnWrite;
    }

    @Config("iceberg.extended-statistics.collect-on-write")
    @ConfigDescription(COLLECT_EXTENDED_STATISTICS_ON_WRITE_DESCRIPTION)
    public IcebergConfig setCollectExtendedStatisticsOnWrite(boolean collectExtendedStatisticsOnWrite)
    {
        this.collectExtendedStatisticsOnWrite = collectExtendedStatisticsOnWrite;
        return this;
    }

    @NotNull
    public NdvSketchAlgorithm getNdvSketchAlgorithm()
    {
        return ndvSketchAlgorithm;
    }

    @Config("iceberg.extended-statistics.ndv-sketch-algorithm")
    @ConfigDescription("Algorithm for number of distinct values (NDV) statistics sketches")
    public IcebergConfig setNdvSketchAlgorithm(NdvSketchAlgorithm ndvSketchAlgorithm)
    {
        this.ndvSketchAlgorithm = ndvSketchAlgorithm;
        return this;
    }

    public boolean isProjectionPushdownEnabled()
    {
        return projectionPushdownEnabled;
    }

    @Config("iceberg.projection-pushdown-enabled")
    @ConfigDescription("Read only required fields of ROW and VARIANT columns")
    public IcebergConfig setProjectionPushdownEnabled(boolean projectionPushdownEnabled)
    {
        this.projectionPushdownEnabled = projectionPushdownEnabled;
        return this;
    }

    public boolean isAggregationPushdownEnabled()
    {
        return aggregationPushdownEnabled;
    }

    @Config("iceberg.aggregation-pushdown-enabled")
    @ConfigDescription("Answer count, min, and max aggregations from table metadata when the file statistics are exact")
    public IcebergConfig setAggregationPushdownEnabled(boolean aggregationPushdownEnabled)
    {
        this.aggregationPushdownEnabled = aggregationPushdownEnabled;
        return this;
    }

    public boolean isRegisterTableProcedureEnabled()
    {
        return registerTableProcedureEnabled;
    }

    @Config("iceberg.register-table-procedure.enabled")
    @ConfigDescription("Allow users to call the register_table procedure")
    public IcebergConfig setRegisterTableProcedureEnabled(boolean registerTableProcedureEnabled)
    {
        this.registerTableProcedureEnabled = registerTableProcedureEnabled;
        return this;
    }

    public boolean isAddFilesProcedureEnabled()
    {
        return addFilesProcedureEnabled;
    }

    @Config("iceberg.add-files-procedure.enabled")
    @LegacyConfig("iceberg.add_files-procedure.enabled")
    @ConfigDescription("Allow users to call the add_files procedure")
    public IcebergConfig setAddFilesProcedureEnabled(boolean addFilesProcedureEnabled)
    {
        this.addFilesProcedureEnabled = addFilesProcedureEnabled;
        return this;
    }

    public Optional<String> getHiveCatalogName()
    {
        return hiveCatalogName;
    }

    @Config("iceberg.hive-catalog-name")
    @ConfigDescription("Catalog to redirect to when a Hive table is referenced")
    public IcebergConfig setHiveCatalogName(String hiveCatalogName)
    {
        this.hiveCatalogName = Optional.ofNullable(hiveCatalogName);
        return this;
    }

    @Min(FORMAT_VERSION_SUPPORT_MIN)
    @Max(FORMAT_VERSION_SUPPORT_MAX)
    public int getFormatVersion()
    {
        return formatVersion;
    }

    @Config("iceberg.format-version")
    @ConfigDescription("Default Iceberg table format version")
    public IcebergConfig setFormatVersion(int formatVersion)
    {
        this.formatVersion = formatVersion;
        return this;
    }

    @NotNull
    public Duration getExpireSnapshotsMinRetention()
    {
        return expireSnapshotsMinRetention;
    }

    @Config(EXPIRE_SNAPSHOTS_MIN_RETENTION)
    @LegacyConfig("iceberg.expire_snapshots.min-retention")
    @ConfigDescription("Minimal retention period for expire_snapshot procedure")
    public IcebergConfig setExpireSnapshotsMinRetention(Duration expireSnapshotsMinRetention)
    {
        this.expireSnapshotsMinRetention = expireSnapshotsMinRetention;
        return this;
    }

    @NotNull
    public Duration getRemoveOrphanFilesMinRetention()
    {
        return removeOrphanFilesMinRetention;
    }

    @Config(REMOVE_ORPHAN_FILES_MIN_RETENTION)
    @LegacyConfig("iceberg.remove_orphan_files.min-retention")
    @ConfigDescription("Minimal retention period for remove_orphan_files procedure")
    public IcebergConfig setRemoveOrphanFilesMinRetention(Duration removeOrphanFilesMinRetention)
    {
        this.removeOrphanFilesMinRetention = removeOrphanFilesMinRetention;
        return this;
    }

    public DataSize getTargetMaxFileSize()
    {
        return targetMaxFileSize;
    }

    @LegacyConfig("hive.target-max-file-size")
    @Config("iceberg.target-max-file-size")
    @ConfigDescription("Target maximum size of written files; the actual size may be larger")
    public IcebergConfig setTargetMaxFileSize(DataSize targetMaxFileSize)
    {
        this.targetMaxFileSize = targetMaxFileSize;
        return this;
    }

    @NotNull
    public DataSize getIdleWriterMinFileSize()
    {
        return idleWriterMinFileSize;
    }

    @Config("iceberg.idle-writer-min-file-size")
    @ConfigDescription("Minimum data written by a single partition writer before it can be consider as 'idle' and could be closed by the engine")
    public IcebergConfig setIdleWriterMinFileSize(DataSize idleWriterMinFileSize)
    {
        this.idleWriterMinFileSize = idleWriterMinFileSize;
        return this;
    }

    public Optional<DataSize> getMaxSplitSize()
    {
        return maxSplitSize;
    }

    @Config("iceberg.max-split-size")
    @ConfigDescription("Target maximum split size for Iceberg tables")
    public IcebergConfig setMaxSplitSize(DataSize maxSplitSize)
    {
        this.maxSplitSize = Optional.ofNullable(maxSplitSize);
        return this;
    }

    public boolean isDeleteSchemaLocationsFallback()
    {
        return this.deleteSchemaLocationsFallback;
    }

    @LegacyConfig("hive.delete-schema-locations-fallback")
    @Config("iceberg.delete-schema-locations-fallback")
    @ConfigDescription("Whether schema locations should be deleted when Trino can't determine whether they contain external files.")
    public IcebergConfig setDeleteSchemaLocationsFallback(boolean deleteSchemaLocationsFallback)
    {
        this.deleteSchemaLocationsFallback = deleteSchemaLocationsFallback;
        return this;
    }

    @Config("iceberg.minimum-assigned-split-weight")
    @ConfigDescription("Minimum weight that a split can be assigned")
    public IcebergConfig setMinimumAssignedSplitWeight(Ratio minimumAssignedSplitWeight)
    {
        this.minimumAssignedSplitWeight = minimumAssignedSplitWeight;
        return this;
    }

    @NotNull
    @MinRatio(value = "0", inclusive = false)
    @MaxRatio("1")
    public Ratio getMinimumAssignedSplitWeight()
    {
        return minimumAssignedSplitWeight;
    }

    @Deprecated
    public boolean isHideMaterializedViewStorageTable()
    {
        return hideMaterializedViewStorageTable;
    }

    @Deprecated
    @Config("iceberg.materialized-views.hide-storage-table")
    @ConfigDescription("Hide materialized view storage tables in metastore")
    public IcebergConfig setHideMaterializedViewStorageTable(boolean hideMaterializedViewStorageTable)
    {
        this.hideMaterializedViewStorageTable = hideMaterializedViewStorageTable;
        return this;
    }

    @Deprecated
    @NotNull
    public Optional<String> getMaterializedViewsStorageSchema()
    {
        return materializedViewsStorageSchema;
    }

    @Deprecated
    @Config("iceberg.materialized-views.storage-schema")
    @ConfigDescription("Schema for creating materialized views storage tables")
    public IcebergConfig setMaterializedViewsStorageSchema(String materializedViewsStorageSchema)
    {
        this.materializedViewsStorageSchema = Optional.ofNullable(materializedViewsStorageSchema);
        return this;
    }

    public boolean isSortedWritingEnabled()
    {
        return sortedWritingEnabled;
    }

    @Config("iceberg.sorted-writing-enabled")
    @ConfigDescription("Enable sorted writing to tables with a specified sort order")
    public IcebergConfig setSortedWritingEnabled(boolean sortedWritingEnabled)
    {
        this.sortedWritingEnabled = sortedWritingEnabled;
        return this;
    }

    @NotNull
    public Optional<String> getSortedWritingLocalStagingPath()
    {
        return sortedWritingLocalStagingPath;
    }

    @Config("iceberg.sorted-writing.local-staging-path")
    @ConfigDescription("Use provided local directory for staging writes to sorted tables. Use ${USER} placeholder to use different location for each user")
    public IcebergConfig setSortedWritingLocalStagingPath(String sortedWritingLocalStagingPath)
    {
        this.sortedWritingLocalStagingPath = Optional.ofNullable(sortedWritingLocalStagingPath);
        return this;
    }

    @AssertTrue(message = "iceberg.sorted-writing.local-staging-path must not use any prefix other than file:// or local://")
    public boolean isSortedWritingLocalStagingPathValid()
    {
        if (sortedWritingLocalStagingPath.isEmpty()) {
            return true;
        }
        Optional<String> scheme = Location.of(sortedWritingLocalStagingPath.get()).scheme();
        return scheme.isEmpty()
                || scheme.equals(Optional.of("file"))
                || scheme.equals(Optional.of("local"));
    }

    @Config("iceberg.query-partition-filter-required")
    @ConfigDescription("Require a filter on at least one partition column")
    public IcebergConfig setQueryPartitionFilterRequired(boolean queryPartitionFilterRequired)
    {
        this.queryPartitionFilterRequired = queryPartitionFilterRequired;
        return this;
    }

    public boolean isQueryPartitionFilterRequired()
    {
        return queryPartitionFilterRequired;
    }

    public Set<String> getQueryPartitionFilterRequiredSchemas()
    {
        return queryPartitionFilterRequiredSchemas;
    }

    @Config("iceberg.query-partition-filter-required-schemas")
    @ConfigDescription("List of schemas for which filter on partition column is enforced")
    public IcebergConfig setQueryPartitionFilterRequiredSchemas(Set<String> queryPartitionFilterRequiredSchemas)
    {
        this.queryPartitionFilterRequiredSchemas = queryPartitionFilterRequiredSchemas.stream()
                .map(value -> value.toLowerCase(ENGLISH))
                .collect(toImmutableSet());
        return this;
    }

    @Min(0)
    public int getSplitManagerThreads()
    {
        return splitManagerThreads;
    }

    @Config("iceberg.split-manager-threads")
    @ConfigDescription("Number of threads to use for generating splits")
    public IcebergConfig setSplitManagerThreads(String splitManagerThreads)
    {
        this.splitManagerThreads = ThreadCountParser.DEFAULT.parse(splitManagerThreads);
        return this;
    }

    @Min(0)
    public int getPlanningThreads()
    {
        return planningThreads;
    }

    @Config("iceberg.planning-threads")
    @ConfigDescription("Number of threads to use for metadata scans in planning")
    public IcebergConfig setPlanningThreads(String planningThreads)
    {
        this.planningThreads = ThreadCountParser.DEFAULT.parse(planningThreads);
        return this;
    }

    @Min(0)
    public int getFileDeleteThreads()
    {
        return fileDeleteThreads;
    }

    @Config("iceberg.file-delete-threads")
    @ConfigDescription("Number of threads to use for deleting files when running the `expire_snapshots` or `remove_orphan_files` procedure, or when executing `DROP TABLE` queries")
    public IcebergConfig setFileDeleteThreads(String fileDeleteThreads)
    {
        this.fileDeleteThreads = ThreadCountParser.DEFAULT.parse(fileDeleteThreads);
        return this;
    }

    @Min(0)
    public int getDeleteLoadingParallelism()
    {
        return deleteLoadingParallelism;
    }

    @Config("iceberg.delete-loading.parallelism")
    @ConfigDescription("Maximum number of delete files opened and deletion vectors read in parallel per catalog per node, or 0 to open them on the thread reading the split. Delete files are always decoded on the thread reading the split")
    public IcebergConfig setDeleteLoadingParallelism(String deleteLoadingParallelism)
    {
        this.deleteLoadingParallelism = ThreadCountParser.DEFAULT.parse(deleteLoadingParallelism);
        return this;
    }

    public List<String> getAllowedExtraProperties()
    {
        return allowedExtraProperties;
    }

    @Config("iceberg.allowed-extra-properties")
    @ConfigDescription("List of extra properties that are allowed to be set on Iceberg tables")
    public IcebergConfig setAllowedExtraProperties(List<String> allowedExtraProperties)
    {
        this.allowedExtraProperties = ImmutableList.copyOf(allowedExtraProperties);
        checkArgument(!allowedExtraProperties.contains("*") || allowedExtraProperties.size() == 1,
                "Wildcard * should be the only element in the list");
        return this;
    }

    public boolean isIncrementalRefreshEnabled()
    {
        return incrementalRefreshEnabled;
    }

    @Config("iceberg.incremental-refresh-enabled")
    @ConfigDescription("Enable Incremental refresh for MVs backed by Iceberg tables, when possible")
    public IcebergConfig setIncrementalRefreshEnabled(boolean incrementalRefreshEnabled)
    {
        this.incrementalRefreshEnabled = incrementalRefreshEnabled;
        return this;
    }

    @Min(0)
    public int getMaterializedViewRefreshMaxSnapshotsToExpire()
    {
        return materializedViewRefreshMaxSnapshotsToExpire;
    }

    @Config("iceberg.materialized-views.refresh-max-snapshots-to-expire")
    @ConfigDescription("Maximum number of snapshots to remove during materialized view refresh")
    public IcebergConfig setMaterializedViewRefreshMaxSnapshotsToExpire(int materializedViewRefreshMaxSnapshotsToExpire)
    {
        this.materializedViewRefreshMaxSnapshotsToExpire = materializedViewRefreshMaxSnapshotsToExpire;
        return this;
    }

    @NotNull
    public Duration getMaterializedViewRefreshSnapshotRetentionPeriod()
    {
        return materializedViewRefreshSnapshotRetentionPeriod;
    }

    @Config("iceberg.materialized-views.refresh-snapshot-retention-period")
    @ConfigDescription("Retention threshold to use when expiring snapshots during materialized view refresh")
    public IcebergConfig setMaterializedViewRefreshSnapshotRetentionPeriod(Duration materializedViewRefreshSnapshotRetentionPeriod)
    {
        this.materializedViewRefreshSnapshotRetentionPeriod = materializedViewRefreshSnapshotRetentionPeriod;
        return this;
    }

    @AssertFalse(message = "iceberg.materialized-views.storage-schema may only be set when iceberg.materialized-views.hide-storage-table is set to false")
    public boolean isStorageSchemaSetWhenHidingIsEnabled()
    {
        return hideMaterializedViewStorageTable && materializedViewsStorageSchema.isPresent();
    }

    public boolean isMetadataCacheEnabled()
    {
        return metadataCacheEnabled;
    }

    @Config("iceberg.metadata-cache.enabled")
    @ConfigDescription("Enables in-memory caching of metadata files on coordinator if fs.cache.enabled is not set to true")
    public IcebergConfig setMetadataCacheEnabled(boolean metadataCacheEnabled)
    {
        this.metadataCacheEnabled = metadataCacheEnabled;
        return this;
    }

    public boolean isObjectStoreLayoutEnabled()
    {
        return objectStoreLayoutEnabled;
    }

    @Config("iceberg.object-store-layout.enabled")
    @ConfigDescription("Enable the Iceberg object store file layout")
    public IcebergConfig setObjectStoreLayoutEnabled(boolean objectStoreLayoutEnabled)
    {
        this.objectStoreLayoutEnabled = objectStoreLayoutEnabled;
        return this;
    }

    @Min(1)
    public int getMetadataParallelism()
    {
        return metadataParallelism;
    }

    @ConfigDescription("Limits metadata enumeration calls parallelism")
    @Config("iceberg.metadata.parallelism")
    public IcebergConfig setMetadataParallelism(int metadataParallelism)
    {
        this.metadataParallelism = metadataParallelism;
        return this;
    }

    public boolean isMetadataVirtualThreadsEnabled()
    {
        return metadataVirtualThreadsEnabled;
    }

    @ConfigDescription("Run blocking metadata enumeration I/O on virtual threads")
    @Config("iceberg.metadata.virtual-threads-enabled")
    public IcebergConfig setMetadataVirtualThreadsEnabled(boolean metadataVirtualThreadsEnabled)
    {
        this.metadataVirtualThreadsEnabled = metadataVirtualThreadsEnabled;
        return this;
    }

    public boolean isBucketExecutionEnabled()
    {
        return bucketExecutionEnabled;
    }

    @Config("iceberg.bucket-execution")
    @ConfigDescription("Enable bucket-aware execution: use physical bucketing information to optimize queries")
    public IcebergConfig setBucketExecutionEnabled(boolean bucketExecutionEnabled)
    {
        this.bucketExecutionEnabled = bucketExecutionEnabled;
        return this;
    }

    @NotNull
    public ParquetFooterCacheType getParquetFooterCacheType()
    {
        return parquetFooterCacheType;
    }

    @Config("iceberg.parquet-footer-cache.type")
    @ConfigDescription("Type of cache to use for Parquet footer metadata")
    public IcebergConfig setParquetFooterCacheType(ParquetFooterCacheType parquetFooterCacheType)
    {
        this.parquetFooterCacheType = parquetFooterCacheType;
        return this;
    }

    @MinDataSize("0B")
    public DataSize getParquetFooterCacheMemoryMaxSize()
    {
        return parquetFooterCacheMemoryMaxSize;
    }

    @Config("iceberg.parquet-footer-cache.memory.max-size")
    @ConfigDescription("Maximum size of the in-memory Parquet footer cache")
    public IcebergConfig setParquetFooterCacheMemoryMaxSize(DataSize parquetFooterCacheMemoryMaxSize)
    {
        this.parquetFooterCacheMemoryMaxSize = parquetFooterCacheMemoryMaxSize;
        return this;
    }

    public boolean isParquetPrefetchEnabled()
    {
        return parquetPrefetchEnabled;
    }

    @Config("iceberg.parquet-prefetch.enabled")
    @ConfigDescription("Prefetch Parquet column data and the page indexes, Bloom filters and dictionaries used for row group pruning from object storage")
    public IcebergConfig setParquetPrefetchEnabled(boolean parquetPrefetchEnabled)
    {
        this.parquetPrefetchEnabled = parquetPrefetchEnabled;
        return this;
    }

    @NotNull
    @MinDataSize("0B")
    public DataSize getParquetPrefetchMaxSize()
    {
        return parquetPrefetchMaxSize;
    }

    @Config("iceberg.parquet-prefetch.max-size")
    @ConfigDescription("Maximum size per file of prefetched Parquet column data, page indexes, Bloom filters and dictionaries waiting to be used")
    public IcebergConfig setParquetPrefetchMaxSize(DataSize parquetPrefetchMaxSize)
    {
        this.parquetPrefetchMaxSize = parquetPrefetchMaxSize;
        return this;
    }

    @Min(1)
    public int getDomainCompactionThreshold()
    {
        return domainCompactionThreshold;
    }

    @Config("iceberg.domain-compaction-threshold")
    @ConfigDescription("Maximum ranges to allow in a tuple domain without compacting it")
    public IcebergConfig setDomainCompactionThreshold(int domainCompactionThreshold)
    {
        this.domainCompactionThreshold = domainCompactionThreshold;
        return this;
    }

    @NotNull
    public VariantShreddingMode getParquetVariantShreddingMode()
    {
        return parquetVariantShreddingMode;
    }

    @Config("iceberg.parquet-variant-shredding-mode")
    @ConfigDescription("Default shredding of variant columns when writing Parquet files")
    public IcebergConfig setParquetVariantShreddingMode(VariantShreddingMode parquetVariantShreddingMode)
    {
        this.parquetVariantShreddingMode = parquetVariantShreddingMode;
        return this;
    }
}
