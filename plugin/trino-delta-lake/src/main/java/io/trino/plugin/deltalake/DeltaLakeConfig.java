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

import com.google.common.annotations.VisibleForTesting;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigHidden;
import io.airlift.configuration.DefunctConfig;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDuration;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinDuration;
import io.airlift.units.MinRatio;
import io.airlift.units.Ratio;
import io.trino.plugin.base.configuration.ThreadCountParser;
import io.trino.plugin.hive.HiveCompressionOption;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.joda.time.DateTimeZone;

import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.SECONDS;

@DefunctConfig({
        "delta.experimental.ignore-checkpoint-write-failures",
        "delta.legacy-create-table-with-existing-location.enabled",
        "delta.max-initial-splits",
        "delta.max-initial-split-size",
        "delta.metadata.cache-size",
        "delta.metadata.live-files.cache-size",
        "delta.metadata.live-files.cache-ttl",
        "delta.checkpoint-filtering.enabled",
})
public class DeltaLakeConfig
{
    public static final String EXTENDED_STATISTICS_ENABLED = "delta.extended-statistics.enabled";
    public static final String VACUUM_MIN_RETENTION = "delta.vacuum.min-retention";
    public static final DataSize DEFAULT_TRANSACTION_LOG_MAX_CACHED_SIZE = DataSize.of(16, MEGABYTE);

    @VisibleForTesting
    static final DataSize DEFAULT_METADATA_CACHE_MAX_RETAINED_SIZE = DataSize.succinctBytes(Math.floorDiv(Runtime.getRuntime().maxMemory(), 20L));

    private Duration metadataCacheTtl = new Duration(30, TimeUnit.MINUTES);
    private DataSize metadataCacheMaxRetainedSize = DEFAULT_METADATA_CACHE_MAX_RETAINED_SIZE;
    private Duration tableStatisticsCacheTtl = new Duration(1, TimeUnit.HOURS);
    private DataSize tableStatisticsCacheMaxRetainedSize = DataSize.of(128, MEGABYTE);
    private DataSize transactionLogMaxCachedFileSize = DEFAULT_TRANSACTION_LOG_MAX_CACHED_SIZE;
    private int domainCompactionThreshold = 1000;
    private int maxOutstandingSplits = 1_000;
    private int maxSplitsPerSecond = Integer.MAX_VALUE;
    private DataSize maxSplitSize = DataSize.of(128, MEGABYTE);
    private Ratio minimumAssignedSplitWeight = Ratio.of(0.05);
    private int maxPartitionsPerWriter = 100;
    private boolean s3TransactionLogConditionalWritesEnabled = true;
    private boolean unsafeWritesEnabled;
    private boolean checkpointRowStatisticsWritingEnabled = true;
    private long defaultCheckpointWritingInterval = 10;
    private Duration vacuumMinRetention = new Duration(7, DAYS);
    private Optional<String> hiveCatalogName = Optional.empty();
    private Duration dynamicFilteringWaitTimeout = new Duration(0, SECONDS);
    private boolean tableStatisticsEnabled = true;
    private boolean extendedStatisticsEnabled = true;
    private boolean collectExtendedStatisticsOnWrite = true;
    private HiveCompressionOption compressionCodec = HiveCompressionOption.ZSTD;
    private long perTransactionMetastoreCacheMaximumSize = 1000;
    private boolean storeTableMetadataEnabled;
    private int storeTableMetadataThreads = 5;
    private Duration storeTableMetadataInterval = new Duration(1, SECONDS);
    private boolean deleteSchemaLocationsFallback;
    private String parquetTimeZone = TimeZone.getDefault().getID();
    private DataSize targetMaxFileSize = DataSize.of(1, GIGABYTE);
    private DataSize idleWriterMinFileSize = DataSize.of(16, MEGABYTE);
    private boolean uniqueTableLocation = true;
    private boolean registerTableProcedureEnabled;
    private boolean projectionPushdownEnabled = true;
    private boolean queryPartitionFilterRequired;
    private boolean deletionVectorsEnabled;
    private boolean objectStoreLayoutEnabled;
    private boolean deltaLogBlobCacheDisabled;
    private int metadataParallelism = 8;
    private boolean metadataVirtualThreadsEnabled = true;
    private int checkpointProcessingParallelism = 4;
    private boolean loadMetadataFromChecksumFile = true;
    private long checkpointSidecarMaxEntries = 50_000;
    private boolean checkpointSidecarSortByPartitionEnabled;

    public Duration getMetadataCacheTtl()
    {
        return metadataCacheTtl;
    }

    @Config("delta.metadata.cache-ttl")
    @ConfigDescription("Caching duration for Delta table metadata (e.g. table schema, partition info)")
    public DeltaLakeConfig setMetadataCacheTtl(Duration metadataCacheTtl)
    {
        this.metadataCacheTtl = metadataCacheTtl;
        return this;
    }

    public DataSize getMetadataCacheMaxRetainedSize()
    {
        return metadataCacheMaxRetainedSize;
    }

    @Config("delta.metadata.cache-max-retained-size")
    @ConfigDescription("Maximum retained size of Delta table metadata stored in cache")
    public DeltaLakeConfig setMetadataCacheMaxRetainedSize(DataSize metadataCacheMaxRetainedSize)
    {
        this.metadataCacheMaxRetainedSize = metadataCacheMaxRetainedSize;
        return this;
    }

    public Duration getTableStatisticsCacheTtl()
    {
        return tableStatisticsCacheTtl;
    }

    @Config("delta.table-statistics.cache-ttl")
    @ConfigDescription("Caching duration for table statistics computed from the transaction log and for extended statistics. 0s disables both caches")
    public DeltaLakeConfig setTableStatisticsCacheTtl(Duration tableStatisticsCacheTtl)
    {
        this.tableStatisticsCacheTtl = tableStatisticsCacheTtl;
        return this;
    }

    public DataSize getTableStatisticsCacheMaxRetainedSize()
    {
        return tableStatisticsCacheMaxRetainedSize;
    }

    @Config("delta.table-statistics.cache-max-retained-size")
    @ConfigDescription("Maximum retained size of table statistics stored in cache")
    public DeltaLakeConfig setTableStatisticsCacheMaxRetainedSize(DataSize tableStatisticsCacheMaxRetainedSize)
    {
        this.tableStatisticsCacheMaxRetainedSize = tableStatisticsCacheMaxRetainedSize;
        return this;
    }

    public DataSize getTransactionLogMaxCachedFileSize()
    {
        return transactionLogMaxCachedFileSize;
    }

    @Config("delta.transaction-log.max-cached-file-size")
    @ConfigDescription("Maximum size of delta transaction log file that will be cached in memory")
    public DeltaLakeConfig setTransactionLogMaxCachedFileSize(DataSize transactionLogMaxCachedFileSize)
    {
        this.transactionLogMaxCachedFileSize = transactionLogMaxCachedFileSize;
        return this;
    }

    @Min(1)
    public int getDomainCompactionThreshold()
    {
        return domainCompactionThreshold;
    }

    @Config("delta.domain-compaction-threshold")
    @ConfigDescription("Maximum ranges to allow in a tuple domain without compacting it")
    public DeltaLakeConfig setDomainCompactionThreshold(int domainCompactionThreshold)
    {
        this.domainCompactionThreshold = domainCompactionThreshold;
        return this;
    }

    public int getMaxOutstandingSplits()
    {
        return maxOutstandingSplits;
    }

    @Config("delta.max-outstanding-splits")
    @ConfigDescription("Target number of buffered splits for each table scan in a query, before the scheduler tries to pause itself")
    public DeltaLakeConfig setMaxOutstandingSplits(int maxOutstandingSplits)
    {
        this.maxOutstandingSplits = maxOutstandingSplits;
        return this;
    }

    @Min(1)
    public int getMaxSplitsPerSecond()
    {
        return maxSplitsPerSecond;
    }

    @Config("delta.max-splits-per-second")
    @ConfigDescription("Throttles the maximum number of splits that can be assigned to tasks per second")
    public DeltaLakeConfig setMaxSplitsPerSecond(int maxSplitsPerSecond)
    {
        this.maxSplitsPerSecond = maxSplitsPerSecond;
        return this;
    }

    @NotNull
    public DataSize getMaxSplitSize()
    {
        return maxSplitSize;
    }

    @Config("delta.max-split-size")
    public DeltaLakeConfig setMaxSplitSize(DataSize maxSplitSize)
    {
        this.maxSplitSize = maxSplitSize;
        return this;
    }

    @Config("delta.minimum-assigned-split-weight")
    @ConfigDescription("Minimum weight that a split can be assigned")
    public DeltaLakeConfig setMinimumAssignedSplitWeight(Ratio minimumAssignedSplitWeight)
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

    @Min(1)
    public int getMaxPartitionsPerWriter()
    {
        return maxPartitionsPerWriter;
    }

    @Config("delta.max-partitions-per-writer")
    @ConfigDescription("Maximum number of partitions per writer")
    public DeltaLakeConfig setMaxPartitionsPerWriter(int maxPartitionsPerWriter)
    {
        this.maxPartitionsPerWriter = maxPartitionsPerWriter;
        return this;
    }

    public boolean isS3TransactionLogConditionalWritesEnabled()
    {
        return s3TransactionLogConditionalWritesEnabled;
    }

    @Config("delta.s3.transaction-log-conditional-writes.enabled")
    @LegacyConfig("s3.exclusive-create")
    @ConfigDescription("Whether to use conditional writes when writing Delta table transaction log files on S3. If false, lock-file based synchronization will be used.")
    public DeltaLakeConfig setS3TransactionLogConditionalWritesEnabled(boolean s3TransactionLogConditionalWritesEnabled)
    {
        this.s3TransactionLogConditionalWritesEnabled = s3TransactionLogConditionalWritesEnabled;
        return this;
    }

    public boolean getUnsafeWritesEnabled()
    {
        return unsafeWritesEnabled;
    }

    @Config("delta.enable-non-concurrent-writes")
    public DeltaLakeConfig setUnsafeWritesEnabled(boolean unsafeWritesEnabled)
    {
        this.unsafeWritesEnabled = unsafeWritesEnabled;
        return this;
    }

    @Config("delta.default-checkpoint-writing-interval")
    @ConfigDescription("How often (in number of transactions) to write checkpoint of transaction log")
    public DeltaLakeConfig setDefaultCheckpointWritingInterval(long defaultCheckpointWritingInterval)
    {
        this.defaultCheckpointWritingInterval = defaultCheckpointWritingInterval;
        return this;
    }

    @Min(1)
    public long getDefaultCheckpointWritingInterval()
    {
        return defaultCheckpointWritingInterval;
    }

    @NotNull
    public Duration getVacuumMinRetention()
    {
        return vacuumMinRetention;
    }

    @Config(VACUUM_MIN_RETENTION)
    @ConfigDescription("Minimal retention period for vacuum procedure")
    public DeltaLakeConfig setVacuumMinRetention(Duration vacuumMinRetention)
    {
        this.vacuumMinRetention = vacuumMinRetention;
        return this;
    }

    public Optional<String> getHiveCatalogName()
    {
        return hiveCatalogName;
    }

    @Config("delta.hive-catalog-name")
    @ConfigDescription("Catalog to redirect to when a Hive table is referenced")
    public DeltaLakeConfig setHiveCatalogName(String hiveCatalogName)
    {
        this.hiveCatalogName = Optional.ofNullable(hiveCatalogName);
        return this;
    }

    public boolean isCheckpointRowStatisticsWritingEnabled()
    {
        return checkpointRowStatisticsWritingEnabled;
    }

    @Config("delta.checkpoint-row-statistics-writing.enabled")
    public DeltaLakeConfig setCheckpointRowStatisticsWritingEnabled(boolean checkpointRowStatisticsWritingEnabled)
    {
        this.checkpointRowStatisticsWritingEnabled = checkpointRowStatisticsWritingEnabled;
        return this;
    }

    @NotNull
    public Duration getDynamicFilteringWaitTimeout()
    {
        return dynamicFilteringWaitTimeout;
    }

    @Config("delta.dynamic-filtering.wait-timeout")
    @ConfigDescription("Duration to wait for completion of dynamic filters during split generation")
    public DeltaLakeConfig setDynamicFilteringWaitTimeout(Duration dynamicFilteringWaitTimeout)
    {
        this.dynamicFilteringWaitTimeout = dynamicFilteringWaitTimeout;
        return this;
    }

    public boolean isTableStatisticsEnabled()
    {
        return tableStatisticsEnabled;
    }

    @Config("delta.table-statistics-enabled")
    @ConfigDescription("Expose table statistics")
    public DeltaLakeConfig setTableStatisticsEnabled(boolean tableStatisticsEnabled)
    {
        this.tableStatisticsEnabled = tableStatisticsEnabled;
        return this;
    }

    public boolean isExtendedStatisticsEnabled()
    {
        return extendedStatisticsEnabled;
    }

    @Config(EXTENDED_STATISTICS_ENABLED)
    @ConfigDescription("Enable collection (ANALYZE) and use of extended statistics.")
    public DeltaLakeConfig setExtendedStatisticsEnabled(boolean extendedStatisticsEnabled)
    {
        this.extendedStatisticsEnabled = extendedStatisticsEnabled;
        return this;
    }

    public boolean isCollectExtendedStatisticsOnWrite()
    {
        return collectExtendedStatisticsOnWrite;
    }

    @Config("delta.extended-statistics.collect-on-write")
    @ConfigDescription("Enables automatic column level extended statistics collection on write")
    public DeltaLakeConfig setCollectExtendedStatisticsOnWrite(boolean collectExtendedStatisticsOnWrite)
    {
        this.collectExtendedStatisticsOnWrite = collectExtendedStatisticsOnWrite;
        return this;
    }

    @NotNull
    public HiveCompressionOption getCompressionCodec()
    {
        return compressionCodec;
    }

    @Config("delta.compression-codec")
    @ConfigDescription("Compression codec to use when writing new data files")
    public DeltaLakeConfig setCompressionCodec(HiveCompressionOption compressionCodec)
    {
        this.compressionCodec = compressionCodec;
        return this;
    }

    @Min(1)
    public long getPerTransactionMetastoreCacheMaximumSize()
    {
        return perTransactionMetastoreCacheMaximumSize;
    }

    @LegacyConfig("hive.per-transaction-metastore-cache-maximum-size")
    @Config("delta.per-transaction-metastore-cache-maximum-size")
    public DeltaLakeConfig setPerTransactionMetastoreCacheMaximumSize(long perTransactionMetastoreCacheMaximumSize)
    {
        this.perTransactionMetastoreCacheMaximumSize = perTransactionMetastoreCacheMaximumSize;
        return this;
    }

    public boolean isStoreTableMetadataEnabled()
    {
        return storeTableMetadataEnabled;
    }

    @Config("delta.metastore.store-table-metadata")
    @ConfigDescription("Store table metadata in metastore")
    public DeltaLakeConfig setStoreTableMetadataEnabled(boolean storeTableMetadataEnabled)
    {
        this.storeTableMetadataEnabled = storeTableMetadataEnabled;
        return this;
    }

    @Min(0) // Allow 0 to use the same thread for testing purpose
    public int getStoreTableMetadataThreads()
    {
        return storeTableMetadataThreads;
    }

    @Config("delta.metastore.store-table-metadata-threads")
    @ConfigDescription("Number of threads used for storing table metadata in metastore")
    public DeltaLakeConfig setStoreTableMetadataThreads(String storeTableMetadataThreads)
    {
        this.storeTableMetadataThreads = ThreadCountParser.DEFAULT.parse(storeTableMetadataThreads);
        return this;
    }

    @MinDuration("0ms")
    @MaxDuration("1h")
    public Duration getStoreTableMetadataInterval()
    {
        return storeTableMetadataInterval;
    }

    @ConfigHidden
    @Config("delta.metastore.store-table-metadata-interval")
    @ConfigDescription("Interval to store table metadata in metastore")
    public DeltaLakeConfig setStoreTableMetadataInterval(Duration storeTableMetadataInterval)
    {
        this.storeTableMetadataInterval = storeTableMetadataInterval;
        return this;
    }

    public boolean isDeleteSchemaLocationsFallback()
    {
        return this.deleteSchemaLocationsFallback;
    }

    @Config("delta.delete-schema-locations-fallback")
    @ConfigDescription("Whether schema locations should be deleted when Trino can't determine whether they contain external files.")
    public DeltaLakeConfig setDeleteSchemaLocationsFallback(boolean deleteSchemaLocationsFallback)
    {
        this.deleteSchemaLocationsFallback = deleteSchemaLocationsFallback;
        return this;
    }

    public DateTimeZone getParquetDateTimeZone()
    {
        return DateTimeZone.forID(parquetTimeZone);
    }

    @NotNull
    public String getParquetTimeZone()
    {
        return parquetTimeZone;
    }

    @LegacyConfig("hive.parquet.time-zone")
    @Config("delta.parquet.time-zone")
    @ConfigDescription("Time zone for Parquet read and write")
    public DeltaLakeConfig setParquetTimeZone(String parquetTimeZone)
    {
        this.parquetTimeZone = parquetTimeZone;
        return this;
    }

    @NotNull
    public DataSize getTargetMaxFileSize()
    {
        return targetMaxFileSize;
    }

    @Config("delta.target-max-file-size")
    @ConfigDescription("Target maximum size of written files; the actual size may be larger")
    public DeltaLakeConfig setTargetMaxFileSize(DataSize targetMaxFileSize)
    {
        this.targetMaxFileSize = targetMaxFileSize;
        return this;
    }

    @NotNull
    public DataSize getIdleWriterMinFileSize()
    {
        return idleWriterMinFileSize;
    }

    @Config("delta.idle-writer-min-file-size")
    @ConfigDescription("Minimum data written by a single partition writer before it can be considered as 'idle' and could be closed by the engine")
    public DeltaLakeConfig setIdleWriterMinFileSize(DataSize idleWriterMinFileSize)
    {
        this.idleWriterMinFileSize = idleWriterMinFileSize;
        return this;
    }

    public boolean isUniqueTableLocation()
    {
        return uniqueTableLocation;
    }

    @Config("delta.unique-table-location")
    @ConfigDescription("Use randomized, unique table locations")
    public DeltaLakeConfig setUniqueTableLocation(boolean uniqueTableLocation)
    {
        this.uniqueTableLocation = uniqueTableLocation;
        return this;
    }

    public boolean isRegisterTableProcedureEnabled()
    {
        return registerTableProcedureEnabled;
    }

    @Config("delta.register-table-procedure.enabled")
    @ConfigDescription("Allow users to call the register_table procedure")
    public DeltaLakeConfig setRegisterTableProcedureEnabled(boolean registerTableProcedureEnabled)
    {
        this.registerTableProcedureEnabled = registerTableProcedureEnabled;
        return this;
    }

    public boolean isProjectionPushdownEnabled()
    {
        return projectionPushdownEnabled;
    }

    @Config("delta.projection-pushdown-enabled")
    @ConfigDescription("Read only required fields from a row type")
    public DeltaLakeConfig setProjectionPushdownEnabled(boolean projectionPushdownEnabled)
    {
        this.projectionPushdownEnabled = projectionPushdownEnabled;
        return this;
    }

    public boolean isQueryPartitionFilterRequired()
    {
        return queryPartitionFilterRequired;
    }

    @Config("delta.query-partition-filter-required")
    @ConfigDescription("Require filter on at least one partition column")
    public DeltaLakeConfig setQueryPartitionFilterRequired(boolean queryPartitionFilterRequired)
    {
        this.queryPartitionFilterRequired = queryPartitionFilterRequired;
        return this;
    }

    public boolean isDeletionVectorsEnabled()
    {
        return deletionVectorsEnabled;
    }

    @Config("delta.deletion-vectors-enabled")
    @ConfigDescription("Enable deletion vectors by default for new tables")
    public DeltaLakeConfig setDeletionVectorsEnabled(boolean deletionVectorsEnabled)
    {
        this.deletionVectorsEnabled = deletionVectorsEnabled;
        return this;
    }

    public boolean isObjectStoreLayoutEnabled()
    {
        return objectStoreLayoutEnabled;
    }

    @Config("delta.object-store-layout.enabled")
    @ConfigDescription("Enable the Delta Lake object store file layout by default for new tables")
    public DeltaLakeConfig setObjectStoreLayoutEnabled(boolean objectStoreLayoutEnabled)
    {
        this.objectStoreLayoutEnabled = objectStoreLayoutEnabled;
        return this;
    }

    public boolean isDeltaLogBlobCacheDisabled()
    {
        return deltaLogBlobCacheDisabled;
    }

    @Config("delta.fs.cache.disable-transaction-log-caching")
    @ConfigDescription("Disable blob caching of the _delta_log directory (effective only when fs.cache.enabled=true)")
    public DeltaLakeConfig setDeltaLogBlobCacheDisabled(boolean deltaLogBlobCacheDisabled)
    {
        this.deltaLogBlobCacheDisabled = deltaLogBlobCacheDisabled;
        return this;
    }

    @Min(1)
    public int getMetadataParallelism()
    {
        return metadataParallelism;
    }

    @ConfigDescription("Limits metadata enumeration calls parallelism")
    @Config("delta.metadata.parallelism")
    public DeltaLakeConfig setMetadataParallelism(int metadataParallelism)
    {
        this.metadataParallelism = metadataParallelism;
        return this;
    }

    public boolean isMetadataVirtualThreadsEnabled()
    {
        return metadataVirtualThreadsEnabled;
    }

    @ConfigDescription("Run blocking metadata enumeration I/O on virtual threads")
    @Config("delta.metadata.virtual-threads-enabled")
    public DeltaLakeConfig setMetadataVirtualThreadsEnabled(boolean metadataVirtualThreadsEnabled)
    {
        this.metadataVirtualThreadsEnabled = metadataVirtualThreadsEnabled;
        return this;
    }

    @Min(1)
    public int getCheckpointProcessingParallelism()
    {
        return checkpointProcessingParallelism;
    }

    @ConfigDescription("Limits per table scan checkpoint files processing parallelism")
    @Config("delta.checkpoint-processing.parallelism")
    public DeltaLakeConfig setCheckpointProcessingParallelism(int checkpointProcessingParallelism)
    {
        this.checkpointProcessingParallelism = checkpointProcessingParallelism;
        return this;
    }

    public boolean isLoadMetadataFromChecksumFile()
    {
        return loadMetadataFromChecksumFile;
    }

    @Config("delta.load-metadata-from-checksum-file")
    @ConfigDescription("Read table metadata and protocol from the Delta version checksum file when available, falling back to the transaction log")
    public DeltaLakeConfig setLoadMetadataFromChecksumFile(boolean loadMetadataFromChecksumFile)
    {
        this.loadMetadataFromChecksumFile = loadMetadataFromChecksumFile;
        return this;
    }

    @Min(1)
    public long getCheckpointSidecarMaxEntries()
    {
        return checkpointSidecarMaxEntries;
    }

    @ConfigDescription("Maximum number of add and remove file entries in one sidecar file of a V2 checkpoint")
    @Config("delta.checkpoint-sidecar-max-entries")
    public DeltaLakeConfig setCheckpointSidecarMaxEntries(long checkpointSidecarMaxEntries)
    {
        this.checkpointSidecarMaxEntries = checkpointSidecarMaxEntries;
        return this;
    }

    public boolean isCheckpointSidecarSortByPartitionEnabled()
    {
        return checkpointSidecarSortByPartitionEnabled;
    }

    @ConfigDescription("Sort the file entries of V2 checkpoint sidecars by partition values, enabling faster reads but requiring more coordinator memory during writes")
    @Config("delta.checkpoint-sidecar-sort-by-partition.enabled")
    public DeltaLakeConfig setCheckpointSidecarSortByPartitionEnabled(boolean checkpointSidecarSortByPartitionEnabled)
    {
        this.checkpointSidecarSortByPartitionEnabled = checkpointSidecarSortByPartitionEnabled;
        return this;
    }
}
