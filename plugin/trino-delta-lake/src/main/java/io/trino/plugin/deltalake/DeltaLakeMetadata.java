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
import com.google.common.base.Throwables;
import com.google.common.base.VerifyException;
import com.google.common.collect.Comparators;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableTable;
import com.google.common.collect.Sets;
import com.google.common.collect.Streams;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.stats.cardinality.HyperLogLog;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.metastore.TableInfo;
import io.trino.plugin.base.classloader.ClassLoaderSafeSystemTable;
import io.trino.plugin.base.filter.UtcConstraintExtractor;
import io.trino.plugin.base.projection.ApplyProjectionUtil;
import io.trino.plugin.base.projection.ApplyProjectionUtil.ProjectedColumnRepresentation;
import io.trino.plugin.deltalake.DeltaLakeAnalyzeProperties.AnalyzeMode;
import io.trino.plugin.deltalake.DeltaLakeTable.DeltaLakeColumn;
import io.trino.plugin.deltalake.expression.ParsingException;
import io.trino.plugin.deltalake.expression.SparkExpressionParser;
import io.trino.plugin.deltalake.functions.tablechanges.TableChangesTableFunctionHandle;
import io.trino.plugin.deltalake.metastore.DeltaLakeMetastore;
import io.trino.plugin.deltalake.metastore.DeltaLakeTableMetadataScheduler;
import io.trino.plugin.deltalake.metastore.DeltaLakeTableMetadataScheduler.TableUpdateInfo;
import io.trino.plugin.deltalake.metastore.DeltaLakeTableOperationsProvider;
import io.trino.plugin.deltalake.metastore.DeltaMetastoreTable;
import io.trino.plugin.deltalake.metastore.FileSystemCredentials;
import io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore;
import io.trino.plugin.deltalake.metastore.NotADeltaLakeTableException;
import io.trino.plugin.deltalake.metastore.VendedCredentialsHandle;
import io.trino.plugin.deltalake.procedure.DeltaLakeTableExecuteHandle;
import io.trino.plugin.deltalake.procedure.DeltaLakeTableProcedureId;
import io.trino.plugin.deltalake.procedure.DeltaTableOptimizeHandle;
import io.trino.plugin.deltalake.statistics.CachingExtendedStatisticsAccess;
import io.trino.plugin.deltalake.statistics.CachingTableStatisticsProvider;
import io.trino.plugin.deltalake.statistics.DeltaLakeColumnStatistics;
import io.trino.plugin.deltalake.statistics.ExtendedStatistics;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.CdcEntry;
import io.trino.plugin.deltalake.transactionlog.CommitInfoEntry;
import io.trino.plugin.deltalake.transactionlog.DeletionVectorEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeComputedStatistics;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.ColumnMappingMode;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.IsolationLevel;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.UnsupportedTypeException;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTableDescriptor;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeVersionChecksum;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.RemoveFileEntry;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot;
import io.trino.plugin.deltalake.transactionlog.Transaction;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.plugin.deltalake.transactionlog.TransactionLogEntries;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointWriterManager;
import io.trino.plugin.deltalake.transactionlog.checkpoint.LastCheckpoint;
import io.trino.plugin.deltalake.transactionlog.checkpoint.MetadataAndProtocolEntries;
import io.trino.plugin.deltalake.transactionlog.checkpoint.TransactionLogTail;
import io.trino.plugin.deltalake.transactionlog.reader.FileSystemTransactionLogReader;
import io.trino.plugin.deltalake.transactionlog.reader.TransactionLogReader;
import io.trino.plugin.deltalake.transactionlog.reader.TransactionLogReaderFactory;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeJsonFileStatistics;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionConflictException;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionFailedException;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionLogWriter;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionLogWriterFactory;
import io.trino.plugin.hive.TrinoViewHiveMetastore;
import io.trino.spi.ErrorCode;
import io.trino.spi.Node;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.BeginTableExecuteResult;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnNotFoundException;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorAnalyzeMetadata;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorWritableTableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.RelationType;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.connector.TableColumnsMetadata;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.statistics.ColumnStatisticMetadata;
import io.trino.spi.statistics.ColumnStatisticType;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.statistics.TableStatisticType;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.statistics.TableStatisticsMetadata;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.HyperLogLogType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;
import tools.jackson.core.JacksonException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Predicates.alwaysFalse;
import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.difference;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.trino.filesystem.Locations.appendPath;
import static io.trino.filesystem.Locations.areDirectoryLocationsEquivalent;
import static io.trino.hive.formats.HiveClassNames.HIVE_SEQUENCEFILE_OUTPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.LAZY_SIMPLE_SERDE_CLASS;
import static io.trino.hive.formats.HiveClassNames.SEQUENCEFILE_INPUT_FORMAT_CLASS;
import static io.trino.metastore.StorageFormat.create;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.plugin.base.filter.UtcConstraintExtractor.extractTupleDomain;
import static io.trino.plugin.base.projection.ApplyProjectionUtil.extractSupportedProjectedColumns;
import static io.trino.plugin.base.projection.ApplyProjectionUtil.replaceWithNewVariables;
import static io.trino.plugin.base.util.ExecutorUtil.processWithAdditionalThreads;
import static io.trino.plugin.deltalake.DataFileInfo.DataFileType.DATA;
import static io.trino.plugin.deltalake.DeltaLakeAnalyzeProperties.AnalyzeMode.FULL_REFRESH;
import static io.trino.plugin.deltalake.DeltaLakeAnalyzeProperties.AnalyzeMode.INCREMENTAL;
import static io.trino.plugin.deltalake.DeltaLakeAnalyzeProperties.getColumnNames;
import static io.trino.plugin.deltalake.DeltaLakeAnalyzeProperties.getFilesModifiedAfterProperty;
import static io.trino.plugin.deltalake.DeltaLakeAnalyzeProperties.getRefreshMode;
import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.FILE_MODIFIED_TIME_COLUMN_NAME;
import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.PATH_COLUMN_NAME;
import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.fileModifiedTimeColumnHandle;
import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.fileSizeColumnHandle;
import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.isMetadataColumnHandle;
import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.mergeRowIdColumnHandle;
import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.pathColumnHandle;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.PARTITION_KEY;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.SYNTHESIZED;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_BAD_DATA;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_BAD_WRITE;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_FILESYSTEM_ERROR;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_INVALID_SCHEMA;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_INVALID_TABLE;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.getHiveCatalogName;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isCollectExtendedStatisticsColumnStatisticsOnWrite;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isExtendedStatisticsEnabled;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isLoadMetadataFromChecksumFile;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isProjectionPushdownEnabled;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isQueryPartitionFilterRequired;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isStoreTableMetadataInMetastoreEnabled;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isTableStatisticsEnabled;
import static io.trino.plugin.deltalake.DeltaLakeSplitManager.buildSplitPath;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.CHANGE_DATA_FEED_ENABLED_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.CHECKPOINT_INTERVAL_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.COLUMN_MAPPING_MODE_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.DELETION_VECTORS_ENABLED_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.LOCATION_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.OBJECT_STORE_LAYOUT_ENABLED_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.PARTITIONED_BY_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.getChangeDataFeedEnabled;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.getCheckpointInterval;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.getColumnMappingMode;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.getDeletionVectorsEnabled;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.getLocation;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.getObjectStoreLayoutEnabled;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.getPartitionedBy;
import static io.trino.plugin.deltalake.delete.DeletionVectors.toFileName;
import static io.trino.plugin.deltalake.metastore.DeltaLakeTableMetadataScheduler.containsSchemaString;
import static io.trino.plugin.deltalake.metastore.DeltaLakeTableMetadataScheduler.getLastTransactionVersion;
import static io.trino.plugin.deltalake.metastore.DeltaLakeTableMetadataScheduler.isSameTransactionVersion;
import static io.trino.plugin.deltalake.metastore.DeltaLakeTableMetadataScheduler.tableMetadataParameters;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.TABLE_PROVIDER_PROPERTY;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.TABLE_PROVIDER_VALUE;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.convertToDeltaMetastoreTable;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.verifyDeltaLakeTable;
import static io.trino.plugin.deltalake.procedure.DeltaLakeTableProcedureId.OPTIMIZE;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.APPEND_ONLY_CONFIGURATION_KEY;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.CHECK_CONSTRAINT_KEY_PREFIX;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.COLUMN_MAPPING_PHYSICAL_NAME_CONFIGURATION_KEY;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.ColumnMappingMode.ID;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.ColumnMappingMode.NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.ColumnMappingMode.NONE;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.MAX_COLUMN_ID_CONFIGURATION_KEY;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.changeDataFeedEnabled;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.deserializeType;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.enabledUniversalFormats;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractPartitionColumns;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractSchema;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.generateColumnMetadata;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getCheckConstraints;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getColumnIdentities;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getColumnMappingMode;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getExactColumnNames;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getGeneratedColumnExpressions;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getIsolationLevel;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getMaxColumnId;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.isAppendOnly;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.isDeletionVectorEnabled;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.isDeletionVectorSupported;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.isRandomizeFilePrefixesEnabled;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.serializeColumnType;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.serializeSchemaAsJson;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.serializeStatsAsJson;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.validateType;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.verifySupportedColumnMapping;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.unsupportedReaderFeatures;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.unsupportedWriterFeatures;
import static io.trino.plugin.deltalake.transactionlog.MetadataEntry.DELTA_CHANGE_DATA_FEED_ENABLED_PROPERTY;
import static io.trino.plugin.deltalake.transactionlog.MetadataEntry.DELTA_RANDOMIZE_FILE_PREFIXES_PROPERTY;
import static io.trino.plugin.deltalake.transactionlog.MetadataEntry.configurationForNewTable;
import static io.trino.plugin.deltalake.transactionlog.TemporalTimeTravelUtil.findLatestVersionUsingTemporal;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogAccess.columnsWithStats;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.findLatestCommitVersion;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.getMandatoryCurrentVersion;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.readLastCheckpoint;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.readVersionChecksumFile;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogDir;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogJsonEntryPath;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.TransactionLogTail.getEntriesFromJson;
import static io.trino.plugin.deltalake.util.DeltaLakeDomains.fileModifiedTimeMatchesPredicate;
import static io.trino.plugin.deltalake.util.DeltaLakeDomains.fileSizeMatchesPredicate;
import static io.trino.plugin.deltalake.util.DeltaLakeDomains.getFileModifiedTimeDomain;
import static io.trino.plugin.deltalake.util.DeltaLakeDomains.getFileSizeDomain;
import static io.trino.plugin.deltalake.util.DeltaLakeDomains.getPathDomain;
import static io.trino.plugin.deltalake.util.DeltaLakeDomains.partitionMatchesPredicate;
import static io.trino.plugin.deltalake.util.DeltaLakeDomains.pathMatchesPredicate;
import static io.trino.plugin.hive.HiveMetadata.TRINO_QUERY_ID_NAME;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.metastore.MetastoreUtil.buildInitialPrivilegeSet;
import static io.trino.plugin.hive.util.HiveTypeTranslator.toHiveType;
import static io.trino.plugin.hive.util.HiveUtil.escapeTableName;
import static io.trino.plugin.hive.util.HiveUtil.isDeltaLakeTable;
import static io.trino.plugin.hive.util.HiveUtil.isHiveSystemSchema;
import static io.trino.spi.ErrorType.EXTERNAL;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_ANALYZE_PROPERTY;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.INVALID_SCHEMA_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_FOUND;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.QUERY_REJECTED;
import static io.trino.spi.StandardErrorCode.TABLE_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT;
import static io.trino.spi.StandardErrorCode.UNSUPPORTED_TABLE_TYPE;
import static io.trino.spi.connector.RowChangeParadigm.DELETE_ROW_AND_INSERT_ROW;
import static io.trino.spi.connector.SchemaTableName.schemaTableName;
import static io.trino.spi.predicate.Range.greaterThanOrEqual;
import static io.trino.spi.predicate.Range.lessThanOrEqual;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.predicate.TupleDomain.withColumnDomains;
import static io.trino.spi.predicate.ValueSet.ofRanges;
import static io.trino.spi.statistics.ColumnStatisticType.MAX_VALUE;
import static io.trino.spi.statistics.ColumnStatisticType.MIN_VALUE;
import static io.trino.spi.statistics.ColumnStatisticType.NUMBER_OF_DISTINCT_VALUES_SUMMARY;
import static io.trino.spi.statistics.ColumnStatisticType.NUMBER_OF_NON_NULL_VALUES;
import static io.trino.spi.statistics.ColumnStatisticType.TOTAL_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.blockToNativeValue;
import static io.trino.spi.type.TypeUtils.containsTimestampWithTimeZone;
import static io.trino.spi.type.TypeUtils.containsType;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Math.floorDiv;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.time.Instant.EPOCH;
import static java.util.Collections.unmodifiableMap;
import static java.util.Comparator.naturalOrder;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.UUID.randomUUID;
import static java.util.function.Function.identity;
import static java.util.function.Predicate.not;
import static java.util.stream.Collectors.collectingAndThen;
import static java.util.stream.Collectors.partitioningBy;
import static java.util.stream.Collectors.toUnmodifiableSet;

public class DeltaLakeMetadata
        implements ConnectorMetadata
{
    public static final Logger LOG = Logger.get(DeltaLakeMetadata.class);

    public static final String PATH_PROPERTY = "path";
    public static final StorageFormat DELTA_STORAGE_FORMAT = create(
            LAZY_SIMPLE_SERDE_CLASS,
            SEQUENCEFILE_INPUT_FORMAT_CLASS,
            HIVE_SEQUENCEFILE_OUTPUT_FORMAT_CLASS);
    public static final String CREATE_TABLE_AS_OPERATION = "CREATE TABLE AS SELECT";
    public static final String CREATE_OR_REPLACE_TABLE_AS_OPERATION = "CREATE OR REPLACE TABLE AS SELECT";
    public static final String CREATE_TABLE_OPERATION = "CREATE TABLE";
    public static final String CREATE_OR_REPLACE_TABLE_OPERATION = "CREATE OR REPLACE TABLE";
    public static final String ADD_COLUMN_OPERATION = "ADD COLUMNS";
    public static final String DROP_COLUMN_OPERATION = "DROP COLUMNS";
    public static final String RENAME_COLUMN_OPERATION = "RENAME COLUMN";
    public static final String INSERT_OPERATION = "WRITE";
    public static final String MERGE_OPERATION = "MERGE";
    public static final String UPDATE_OPERATION = "UPDATE"; // used by old Trino versions and Spark
    public static final String DELETE_OPERATION = "DELETE"; // used Trino for whole table/partition deletes as well as Spark
    public static final String TRUNCATE_OPERATION = "TRUNCATE";
    public static final String OPTIMIZE_OPERATION = "OPTIMIZE";
    public static final String SET_TBLPROPERTIES_OPERATION = "SET TBLPROPERTIES";
    public static final String CHANGE_COLUMN_OPERATION = "CHANGE COLUMN";
    public static final int DEFAULT_READER_VERSION = 1;
    public static final int DEFAULT_WRITER_VERSION = 2;
    // The highest reader and writer versions Trino supports
    private static final int MAX_READER_VERSION = 3;
    public static final int MAX_WRITER_VERSION = 7;

    public static final int CDF_SUPPORTED_WRITER_VERSION = 4;
    public static final int COLUMN_MAPPING_MODE_SUPPORTED_READER_VERSION = 2;
    public static final int COLUMN_MAPPING_MODE_SUPPORTED_WRITER_VERSION = 5;
    public static final int TIMESTAMP_NTZ_SUPPORTED_READER_VERSION = 3;
    public static final int TIMESTAMP_NTZ_SUPPORTED_WRITER_VERSION = 7;
    public static final int DELETION_VECTORS_SUPPORTED_READER_VERSION = 3;
    public static final int DELETION_VECTORS_SUPPORTED_WRITER_VERSION = 7;
    private static final RetryPolicy<Object> TRANSACTION_CONFLICT_RETRY_POLICY = RetryPolicy.builder()
            .handleIf(throwable -> Throwables.getCausalChain(throwable).stream().anyMatch(TransactionConflictException.class::isInstance))
            .withDelay(Duration.ofMillis(400))
            .withJitter(Duration.ofMillis(200))
            // Set to a high number to handle high concurrency scenarios, consistent with Delta.io/Spark.
            // See: https://github.com/delta-io/delta/blob/9c932bf/kernel/kernel-api/src/main/java/io/delta/kernel/internal/TransactionBuilderImpl.java#L65
            .withMaxRetries(200)
            .onRetry(event -> LOG.debug(event.getLastException(), "Commit failed on attempt %d, will retry.", event.getAttemptCount()))
            .build();

    // Matches the dummy column Databricks stores in the metastore
    private static final List<Column> DUMMY_DATA_COLUMNS = ImmutableList.of(
            new Column("col", toHiveType(new ArrayType(VarcharType.createUnboundedVarcharType())), Optional.empty(), Map.of()));
    private static final Set<ColumnStatisticType> SUPPORTED_STATISTICS_TYPE = ImmutableSet.<ColumnStatisticType>builder()
            .add(TOTAL_SIZE_IN_BYTES)
            .add(NUMBER_OF_DISTINCT_VALUES_SUMMARY)
            .add(MAX_VALUE)
            .add(MIN_VALUE)
            .add(NUMBER_OF_NON_NULL_VALUES)
            .build();
    private static final String ENABLE_NON_CONCURRENT_WRITES_CONFIGURATION_KEY = "delta.enable-non-concurrent-writes";
    public static final Set<String> UPDATABLE_TABLE_PROPERTIES = ImmutableSet.of(CHANGE_DATA_FEED_ENABLED_PROPERTY, OBJECT_STORE_LAYOUT_ENABLED_PROPERTY);

    public static final Set<String> CHANGE_DATA_FEED_COLUMN_NAMES = ImmutableSet.<String>builder()
            .add("_change_type")
            .add("_commit_version")
            .add("_commit_timestamp")
            .build();

    private static final String CHECK_CONSTRAINT_CONVERT_FAIL_EXPRESSION = "CAST(fail('Failed to convert Delta check constraints to Trino expression') AS boolean)";

    private final DeltaLakeMetastore metastore;
    private final TransactionLogAccess transactionLogAccess;
    private final CachingTableStatisticsProvider tableStatisticsProvider;
    private final DeltaLakeFileSystemFactory fileSystemFactory;
    private final TypeManager typeManager;
    private final TrinoViewHiveMetastore trinoViewHiveMetastore;
    private final CheckpointWriterManager checkpointWriterManager;
    private final long defaultCheckpointInterval;
    private final int domainCompactionThreshold;
    private final boolean unsafeWritesEnabled;
    private final JsonCodec<DataFileInfo> dataFileInfoCodec;
    private final JsonCodec<DeltaLakeMergeResult> mergeResultJsonCodec;
    private final TransactionLogWriterFactory transactionLogWriterFactory;
    private final String nodeVersion;
    private final String nodeId;
    private final AtomicReference<Runnable> rollbackAction = new AtomicReference<>();
    private final CachingExtendedStatisticsAccess statisticsAccess;
    private final boolean deleteSchemaLocationsFallback;
    private final boolean useUniqueTableLocation;
    private final boolean allowManagedTableRename;
    private final DeltaLakeTableMetadataScheduler metadataScheduler;
    private final DeltaLakeTableOperationsProvider tableOperationsProvider;
    private final Map<SchemaTableName, TableUpdateInfo> tableUpdateInfos = new ConcurrentHashMap<>();
    // Pinned by the first read without a requested version; time travel reads must not update it.
    private final Map<SchemaTableName, Long> latestTableVersions = new ConcurrentHashMap<>();
    // Per-transaction memoization of _last_checkpoint contents (Optional.empty() records the negative case).
    // Populated when loadDescriptorFromChecksum or getSnapshot resolves the checkpoint, and consulted by
    // subsequent snapshot loads in the same transaction.
    private final Map<SchemaTableName, Optional<LastCheckpoint>> latestCheckpoints = new ConcurrentHashMap<>();
    private final Map<QueriedTable, TableSnapshot> queriedSnapshots = new ConcurrentHashMap<>();
    private final Executor metadataFetchingExecutor;
    private final TransactionLogReaderFactory transactionLogReaderFactory;
    private final ConnectorExpressionEvaluator evaluator;
    private final DeltaLakeTableCredentialsProvider tableCredentialsProvider;
    private final Map<VendedCredentialsHandle, Optional<FileSystemCredentials>> tableCredentialsMap = new ConcurrentHashMap<>();

    private record QueriedTable(SchemaTableName schemaTableName, long version)
    {
        QueriedTable
        {
            requireNonNull(schemaTableName, "schemaTableName is null");
        }
    }

    public DeltaLakeMetadata(
            DeltaLakeMetastore metastore,
            TransactionLogAccess transactionLogAccess,
            CachingTableStatisticsProvider tableStatisticsProvider,
            DeltaLakeFileSystemFactory fileSystemFactory,
            TypeManager typeManager,
            TrinoViewHiveMetastore trinoViewHiveMetastore,
            int domainCompactionThreshold,
            boolean unsafeWritesEnabled,
            JsonCodec<DataFileInfo> dataFileInfoCodec,
            JsonCodec<DeltaLakeMergeResult> mergeResultJsonCodec,
            TransactionLogWriterFactory transactionLogWriterFactory,
            Node currentNode,
            CheckpointWriterManager checkpointWriterManager,
            long defaultCheckpointInterval,
            boolean deleteSchemaLocationsFallback,
            CachingExtendedStatisticsAccess statisticsAccess,
            DeltaLakeTableMetadataScheduler metadataScheduler,
            DeltaLakeTableOperationsProvider tableOperationsProvider,
            boolean useUniqueTableLocation,
            boolean allowManagedTableRename,
            Executor metadataFetchingExecutor,
            TransactionLogReaderFactory transactionLogReaderFactory,
            ConnectorExpressionEvaluator evaluator,
            DeltaLakeTableCredentialsProvider tableCredentialsProvider)
    {
        this.metastore = requireNonNull(metastore, "metastore is null");
        this.transactionLogAccess = requireNonNull(transactionLogAccess, "transactionLogAccess is null");
        this.tableStatisticsProvider = requireNonNull(tableStatisticsProvider, "tableStatisticsProvider is null");
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.trinoViewHiveMetastore = requireNonNull(trinoViewHiveMetastore, "trinoViewHiveMetastore is null");
        this.domainCompactionThreshold = domainCompactionThreshold;
        this.unsafeWritesEnabled = unsafeWritesEnabled;
        this.dataFileInfoCodec = requireNonNull(dataFileInfoCodec, "dataFileInfoCodec is null");
        this.mergeResultJsonCodec = requireNonNull(mergeResultJsonCodec, "mergeResultJsonCodec is null");
        this.transactionLogWriterFactory = requireNonNull(transactionLogWriterFactory, "transactionLogWriterFactory is null");
        this.nodeVersion = currentNode.getVersion();
        this.nodeId = currentNode.getNodeIdentifier();
        this.checkpointWriterManager = requireNonNull(checkpointWriterManager, "checkpointWriterManager is null");
        this.defaultCheckpointInterval = defaultCheckpointInterval;
        this.statisticsAccess = requireNonNull(statisticsAccess, "statisticsAccess is null");
        this.deleteSchemaLocationsFallback = deleteSchemaLocationsFallback;
        this.metadataScheduler = requireNonNull(metadataScheduler, "metadataScheduler is null");
        this.tableOperationsProvider = requireNonNull(tableOperationsProvider, "tableOperationsProvider is null");
        this.useUniqueTableLocation = useUniqueTableLocation;
        this.allowManagedTableRename = allowManagedTableRename;
        this.metadataFetchingExecutor = requireNonNull(metadataFetchingExecutor, "metadataFetchingExecutor is null");
        this.transactionLogReaderFactory = requireNonNull(transactionLogReaderFactory, "transactionLogLoaderFactory");
        this.evaluator = requireNonNull(evaluator, "evaluator is null");
        this.tableCredentialsProvider = requireNonNull(tableCredentialsProvider, "tableCredentialsProvider is null");
    }

    public TableSnapshot getSnapshot(ConnectorSession session, DeltaMetastoreTable metastoreTable, Optional<Long> atVersion)
    {
        SchemaTableName tableName = metastoreTable.schemaTableName();
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(metastoreTable);
        return getSnapshot(
                tableName,
                atVersion,
                () -> transactionLogAccess.loadSnapshot(
                        session,
                        metastoreTable,
                        tableCredentials,
                        // Load the pinned version (e.g. set from the checksum file), not whatever is latest now
                        atVersion.or(() -> Optional.ofNullable(latestTableVersions.get(tableName))),
                        resolveLastCheckpoint(tableName, fileSystemFactory.create(session, tableCredentials), metastoreTable.location())));
    }

    public TableSnapshot getSnapshot(ConnectorSession session, DeltaLakeTableHandle tableHandle)
    {
        SchemaTableName tableName = tableHandle.getSchemaTableName();
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(tableHandle.toCredentialsHandle());
        long readVersion = tableHandle.getReadVersion();
        return getSnapshot(
                tableName,
                Optional.of(readVersion),
                () -> {
                    Optional<LastCheckpoint> lastCheckpoint = resolveLastCheckpoint(
                            tableName,
                            fileSystemFactory.create(session, tableCredentials),
                            tableHandle.getLocation());
                    if (!tableHandle.isTimeTravel()) {
                        // The read version is the latest version at analysis time, so the cached latest snapshot
                        // can serve it, unless the table changed since then
                        TableSnapshot latestSnapshot = transactionLogAccess.loadSnapshot(session, tableHandle, tableCredentials, Optional.empty(), lastCheckpoint);
                        if (latestSnapshot.getVersion() == readVersion) {
                            return latestSnapshot;
                        }
                    }
                    return transactionLogAccess.loadSnapshot(session, tableHandle, tableCredentials, Optional.of(readVersion), lastCheckpoint);
                });
    }

    private Optional<LastCheckpoint> resolveLastCheckpoint(SchemaTableName tableName, TrinoFileSystem fileSystem, String tableLocation)
    {
        return latestCheckpoints.computeIfAbsent(tableName, _ -> readLastCheckpoint(fileSystem, tableLocation));
    }

    private interface SnapshotSupplier
    {
        TableSnapshot get()
                throws IOException;
    }

    private TableSnapshot getSnapshot(SchemaTableName table, Optional<Long> atVersion, SnapshotSupplier snapshotSupplier)
    {
        Optional<Long> version = atVersion.or(() -> Optional.ofNullable(latestTableVersions.get(table)));

        if (version.isPresent()) {
            QueriedTable queriedTable = new QueriedTable(table, version.get());
            if (queriedSnapshots.containsKey(queriedTable)) {
                return queriedSnapshots.get(queriedTable);
            }
        }

        try {
            TableSnapshot snapshot = snapshotSupplier.get();
            if (atVersion.isEmpty()) {
                Long currentVersion = latestTableVersions.put(table, snapshot.getVersion());
                // in case of concurrent call to get snapshot, we could be in the situation,
                // when latestTableVersions contains version but queriedSnapshots doesn't contain snapshot yet
                checkState(currentVersion == null || currentVersion == snapshot.getVersion(), "latestTableVersions changed concurrently for %s", table);
            }
            queriedSnapshots.put(new QueriedTable(table, snapshot.getVersion()), snapshot);
            return snapshot;
        }
        catch (IOException | RuntimeException e) {
            throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Error getting snapshot for " + table, e);
        }
    }

    private static long getVersion(ConnectorSession session, TrinoFileSystem fileSystem, String tableLocation, ConnectorTableVersion version)
    {
        return switch (version.getPointerType()) {
            case TEMPORAL -> getTemporalSnapshotIdFromVersion(session, fileSystem, tableLocation, version);
            case TARGET_ID -> getTargetVersion(fileSystem, tableLocation, version);
        };
    }

    private static long getTemporalSnapshotIdFromVersion(ConnectorSession session, TrinoFileSystem fileSystem, String tableLocation, ConnectorTableVersion version)
    {
        Type versionType = version.getVersionType();
        if (versionType.equals(DATE)) {
            // Retrieve the latest snapshot made before or at the beginning of the day of the specified date in the session's time zone
            long epochMillis = LocalDate.ofEpochDay((Long) version.getVersion())
                    .atStartOfDay()
                    .atZone(session.getTimeZoneKey().getZoneId())
                    .toInstant()
                    .toEpochMilli();
            return findSnapshotIdAsOfTime(fileSystem, tableLocation, epochMillis);
        }
        if (versionType instanceof TimestampType timestampVersionType) {
            long epochMicrosUtc = timestampVersionType.isShort()
                    ? (long) version.getVersion()
                    : ((LongTimestamp) version.getVersion()).getEpochMicros();
            long epochMillisUtc = floorDiv(epochMicrosUtc, MICROSECONDS_PER_MILLISECOND);
            long epochMillis = LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillisUtc), ZoneOffset.UTC)
                    .atZone(session.getTimeZoneKey().getZoneId())
                    .toInstant()
                    .toEpochMilli();
            return findSnapshotIdAsOfTime(fileSystem, tableLocation, epochMillis);
        }
        if (versionType instanceof TimestampWithTimeZoneType timeZonedVersionType) {
            long epochMillis = timeZonedVersionType.isShort()
                    ? unpackMillisUtc((long) version.getVersion())
                    : ((LongTimestampWithTimeZone) version.getVersion()).getEpochMillis();
            return findSnapshotIdAsOfTime(fileSystem, tableLocation, epochMillis);
        }

        throw new TrinoException(NOT_SUPPORTED, "Unsupported type for temporal table version: " + versionType.getDisplayName());
    }

    private static long findSnapshotIdAsOfTime(TrinoFileSystem fileSystem, String tableLocation, long epochMillis)
    {
        try {
            return findLatestVersionUsingTemporal(fileSystem, tableLocation, epochMillis);
        }
        catch (IOException e) {
            throw new TrinoException(
                    DELTA_LAKE_FILESYSTEM_ERROR,
                    format("Unexpected IO exception occurred while reading the entries under the location %s for finding latest snapshot id before or at %s",
                            tableLocation,
                            Instant.ofEpochMilli(epochMillis)),
                    e);
        }
    }

    private static long getTargetVersion(TrinoFileSystem fileSystem, String tableLocation, ConnectorTableVersion version)
    {
        long snapshotId;
        if (version.getVersionType() == SMALLINT || version.getVersionType() == TINYINT || version.getVersionType() == INTEGER || version.getVersionType() == BIGINT) {
            snapshotId = (long) version.getVersion();
        }
        else {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported type for table version: " + version.getVersionType().getDisplayName());
        }

        try {
            if (!fileSystem.newInputFile(getTransactionLogJsonEntryPath(getTransactionLogDir(tableLocation), snapshotId)).exists()) {
                throw new TrinoException(INVALID_ARGUMENTS, "Delta Lake snapshot ID does not exists: " + snapshotId);
            }
        }
        catch (IOException e) {
            throw new TrinoException(INVALID_ARGUMENTS, "Delta Lake snapshot ID does not exists: " + snapshotId);
        }

        return snapshotId;
    }

    @Override
    public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        VendedCredentialsHandle vendedCredentialsHandle = switch (tableHandle) {
            case DeltaLakeTableHandle deltaLakeTableHandle -> deltaLakeTableHandle.toCredentialsHandle();
            case CorruptedDeltaLakeTableHandle corruptedDeltaLakeTableHandle -> corruptedDeltaLakeTableHandle.toCredentialsHandle();
            default -> throw new IllegalArgumentException("Unsupported ConnectorTableHandle type: " + tableHandle.getClass().getName());
        };
        return getTableCredentials(vendedCredentialsHandle).map(Function.identity());
    }

    @Override
    public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session, ConnectorWritableTableHandle tableHandle)
    {
        VendedCredentialsHandle vendedCredentialsHandle = switch (tableHandle) {
            case DeltaLakeInsertTableHandle insertTableHandle -> insertTableHandle.credentialsHandle();
            case DeltaLakeOutputTableHandle outputTableHandle -> outputTableHandle.toCredentialsHandle();
            case DeltaLakeTableExecuteHandle tableExecuteHandle -> switch (tableExecuteHandle.procedureHandle()) {
                case DeltaTableOptimizeHandle deltaTableOptimizeHandle -> deltaTableOptimizeHandle.getCredentialsHandle();
                default -> throw new IllegalArgumentException("Unsupported ConnectorTableExecuteHandle type: " + tableHandle.getClass().getName());
            };
            default -> throw new IllegalArgumentException("Unsupported ConnectorWritableTableHandle type: " + tableHandle.getClass().getName());
        };

        return getTableCredentials(vendedCredentialsHandle).map(Function.identity());
    }

    @Override
    public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session, ConnectorTableFunctionHandle tableFunctionHandle)
    {
        if (tableFunctionHandle instanceof TableChangesTableFunctionHandle handle) {
            return getTableCredentials(handle.credentialsHandle()).map(Function.identity());
        }
        throw new IllegalArgumentException("Unsupported ConnectorTableFunctionHandle type: " + tableFunctionHandle.getClass().getName());
    }

    private Optional<DeltaLakeTableCredentials> getTableCredentials(DeltaMetastoreTable table)
    {
        return getTableCredentials(VendedCredentialsHandle.of(table));
    }

    public Optional<DeltaLakeTableCredentials> getTableCredentials(VendedCredentialsHandle vendedCredentialsHandle)
    {
        Optional<FileSystemCredentials> credentials = tableCredentialsMap.get(vendedCredentialsHandle);
        if (credentials == null || credentials.isEmpty() || !credentials.get().isValid()) {
            credentials = tableCredentialsProvider.getTableCredentials(vendedCredentialsHandle);
            tableCredentialsMap.put(vendedCredentialsHandle, credentials);
        }
        return credentials.map(fileSystemCredentials -> DeltaLakeTableCredentials.of(vendedCredentialsHandle, fileSystemCredentials));
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return metastore.getAllDatabases().stream()
                .filter(schema -> !schema.equalsIgnoreCase("sys"))
                .collect(toImmutableList());
    }

    private static boolean isHiveTable(Table table)
    {
        return !isDeltaLakeTable(table);
    }

    @Override
    public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName)
    {
        requireNonNull(session, "session is null");
        requireNonNull(tableName, "tableName is null");
        Optional<String> targetCatalogName = getHiveCatalogName(session);
        if (targetCatalogName.isEmpty()) {
            return Optional.empty();
        }
        if (isHiveSystemSchema(tableName.getSchemaName())) {
            return Optional.empty();
        }

        // we need to chop off any "$partitions" and similar suffixes from table name while querying the metastore for the Table object
        int metadataMarkerIndex = tableName.getTableName().lastIndexOf('$');
        SchemaTableName tableNameBase = (metadataMarkerIndex == -1) ? tableName : schemaTableName(
                tableName.getSchemaName(),
                tableName.getTableName().substring(0, metadataMarkerIndex));

        Optional<Table> table = metastore.getRawMetastoreTable(tableNameBase.getSchemaName(), tableNameBase.getTableName());
        if (table.isEmpty() || VIRTUAL_VIEW.name().equals(table.get().getTableType())) {
            return Optional.empty();
        }
        if (isHiveTable(table.get())) {
            // After redirecting, use the original table name, with "$partitions" and similar suffixes
            return targetCatalogName.map(catalog -> new CatalogSchemaTableName(catalog, tableName));
        }
        return Optional.empty();
    }

    @Override
    public LocatedTableHandle getTableHandle(
            ConnectorSession session,
            SchemaTableName tableName,
            Optional<ConnectorTableVersion> startVersion,
            Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Read table with start version is not supported");
        }

        requireNonNull(tableName, "tableName is null");
        if (!DeltaLakeTableName.isDataTable(tableName.getTableName())) {
            // Pretend the table does not exist to produce better error message in case of table redirects to Hive
            return null;
        }
        Optional<Table> metastoreTable = metastore.getRawMetastoreTable(tableName.getSchemaName(), tableName.getTableName());
        if (metastoreTable.isEmpty()) {
            return null;
        }
        DeltaMetastoreTable table = convertToDeltaMetastoreTable(metastoreTable.get());

        String tableLocation = table.location();
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(table);
        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);

        DeltaLakeTableDescriptor descriptor;
        try {
            descriptor = loadDescriptor(session, table, fileSystem, tableLocation, endVersion);
            requireNonEmptyColumns(tableName, descriptor.metadataEntry());
        }
        catch (UnsupportedReaderException e) {
            return new CorruptedDeltaLakeTableHandle(tableName, table.catalogOwned(), table.tableType(), tableLocation, false, e);
        }
        catch (TrinoException e) {
            if (e.getErrorCode().equals(DELTA_LAKE_INVALID_SCHEMA.toErrorCode())) {
                return new CorruptedDeltaLakeTableHandle(tableName, table.catalogOwned(), table.tableType(), tableLocation, true, e);
            }
            throw e;
        }

        MetadataEntry metadataEntry = descriptor.metadataEntry();
        ProtocolEntry protocolEntry = descriptor.protocolEntry();
        long snapshotVersion = descriptor.version();

        verifySupportedColumnMapping(getColumnMappingMode(metadataEntry, protocolEntry));
        if (metadataScheduler.canStoreTableMetadata(session, metadataEntry.getSchemaString(), Optional.ofNullable(metadataEntry.getDescription())) &&
                endVersion.isEmpty() &&
                !isSameTransactionVersion(metastoreTable.get(), snapshotVersion)) {
            tableUpdateInfos.put(tableName, new TableUpdateInfo(session, snapshotVersion, metadataEntry.getSchemaString(), Optional.ofNullable(metadataEntry.getDescription())));
        }
        return new DeltaLakeTableHandle(
                tableName.getSchemaName(),
                tableName.getTableName(),
                table.tableType(),
                tableLocation,
                metadataEntry,
                protocolEntry,
                TupleDomain.all(),
                TupleDomain.all(),
                false,
                Optional.empty(),
                Optional.empty(),
                snapshotVersion,
                endVersion.isPresent());
    }

    /// @throws UnsupportedReaderException if the table requires an unsupported reader, even when its metadata is missing or damaged,
    ///         because such a table cannot be dropped
    private DeltaLakeTableDescriptor loadDescriptor(
            ConnectorSession session,
            DeltaMetastoreTable table,
            TrinoFileSystem fileSystem,
            String tableLocation,
            Optional<ConnectorTableVersion> endVersion)
    {
        Optional<Long> endTableVersion = endVersion.map(version -> getVersion(session, fileSystem, tableLocation, version));

        if (isLoadMetadataFromChecksumFile(session)) {
            Optional<DeltaLakeTableDescriptor> descriptor = loadDescriptorFromChecksum(table.schemaTableName(), fileSystem, tableLocation, endTableVersion);
            if (descriptor.isPresent()) {
                if (endTableVersion.isEmpty()) {
                    latestTableVersions.put(table.schemaTableName(), descriptor.get().version());
                }
                checkSupportedReader(table.schemaTableName(), descriptor.get().protocolEntry());
                return descriptor.get();
            }
        }

        return loadDescriptorFromTransactionLog(session, table, fileSystem, endTableVersion);
    }

    private static void checkSupportedReader(SchemaTableName tableName, ProtocolEntry protocolEntry)
    {
        if (protocolEntry.minReaderVersion() > MAX_READER_VERSION) {
            throw new UnsupportedReaderException(format("Table %s requires Delta Lake reader version %d which is not supported", tableName, protocolEntry.minReaderVersion()));
        }
        Set<String> unsupportedReaderFeatures = unsupportedReaderFeatures(protocolEntry.readerFeatures().orElse(ImmutableSet.of()));
        if (!unsupportedReaderFeatures.isEmpty()) {
            throw new UnsupportedReaderException(format("Table %s requires Delta Lake reader features which are not supported: %s", tableName, unsupportedReaderFeatures));
        }
    }

    private static void requireNonEmptyColumns(SchemaTableName tableName, MetadataEntry metadataEntry)
    {
        if (getExactColumnNames(metadataEntry).isEmpty()) {
            throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Delta table %s has no columns".formatted(tableName));
        }
    }

    private Optional<DeltaLakeTableDescriptor> loadDescriptorFromChecksum(
            SchemaTableName tableName,
            TrinoFileSystem fileSystem,
            String tableLocation,
            Optional<Long> endTableVersion)
    {
        long latestCommitVersion = endTableVersion.orElseGet(() -> resolveLatestCommitVersion(tableName, fileSystem, tableLocation));

        return transactionLogAccess.loadDescriptor(tableName, tableLocation, latestCommitVersion, () -> {
            Optional<DeltaLakeVersionChecksum> versionChecksum;
            try {
                versionChecksum = readVersionChecksumFile(fileSystem, tableLocation, latestCommitVersion);
            }
            catch (IOException | UncheckedIOException e) {
                throw new TrinoException(DELTA_LAKE_FILESYSTEM_ERROR, format("Failed to read checksum file for version %d of table %s", latestCommitVersion, tableName), e);
            }
            if (versionChecksum.isEmpty()) {
                return Optional.empty();
            }
            DeltaLakeVersionChecksum checksum = versionChecksum.get();
            if (checksum.metadata().isEmpty() || checksum.protocol().isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(new DeltaLakeTableDescriptor(latestCommitVersion, checksum.metadata().orElseThrow(), checksum.protocol().orElseThrow()));
        });
    }

    // Reuse the version resolved earlier in this transaction to skip _last_checkpoint and transaction log listing
    private long resolveLatestCommitVersion(SchemaTableName tableName, TrinoFileSystem fileSystem, String tableLocation)
    {
        Long knownVersion = latestTableVersions.get(tableName);
        if (knownVersion != null) {
            return knownVersion;
        }
        Optional<LastCheckpoint> lastCheckpoint;
        OptionalLong commit;
        try {
            lastCheckpoint = readLastCheckpoint(fileSystem, tableLocation);
            commit = findLatestCommitVersion(fileSystem, tableLocation, lastCheckpoint);
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(DELTA_LAKE_FILESYSTEM_ERROR, format("Failed to determine latest commit version for %s", tableName), e);
        }
        if (commit.isEmpty()) {
            throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, format("Delta table %s has no commits", tableName));
        }
        latestCheckpoints.put(tableName, lastCheckpoint);
        return commit.orElseThrow();
    }

    private DeltaLakeTableDescriptor loadDescriptorFromTransactionLog(
            ConnectorSession session,
            DeltaMetastoreTable table,
            TrinoFileSystem fileSystem,
            Optional<Long> endTableVersion)
    {
        TableSnapshot tableSnapshot = getSnapshot(session, table, endTableVersion);
        MetadataAndProtocolEntries logEntries;
        try {
            logEntries = transactionLogAccess.getMetadataAndProtocolEntry(session, fileSystem, tableSnapshot);
        }
        catch (TrinoException e) {
            // The protocol can be known when the metadata cannot be read, for example because the checkpoint is missing
            tableSnapshot.getCachedProtocol().ifPresent(protocol -> checkSupportedReader(table.schemaTableName(), protocol));
            throw e;
        }
        logEntries.protocol().ifPresent(protocol -> checkSupportedReader(table.schemaTableName(), protocol));

        MetadataEntry metadataEntry = logEntries.metadata().orElse(null);
        if (metadataEntry == null) {
            throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Metadata not found in transaction log for " + tableSnapshot.getTable());
        }

        ProtocolEntry protocolEntry = logEntries.protocol().orElse(null);
        if (protocolEntry == null) {
            throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Protocol not found in transaction log for " + tableSnapshot.getTable());
        }

        return new DeltaLakeTableDescriptor(tableSnapshot.getVersion(), metadataEntry, protocolEntry);
    }

    @Override
    public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return new ConnectorTableProperties(
                ((DeltaLakeTableHandle) tableHandle).getEnforcedPartitionConstraint()
                        .transformKeys(ColumnHandle.class::cast),
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of());
    }

    @Override
    public Optional<Type> getSupportedType(ConnectorSession session, Map<String, Object> tableProperties, Type type)
    {
        Type newType = coerceType(type);
        if (type.equals(newType)) {
            return Optional.empty();
        }
        return Optional.of(newType);
    }

    private Type coerceType(Type type)
    {
        if (type instanceof TimestampType) {
            return TIMESTAMP_MICROS;
        }
        if (type instanceof TimestampWithTimeZoneType) {
            return TIMESTAMP_TZ_MICROS;
        }
        if (type instanceof CharType) {
            return VARCHAR;
        }
        if (type instanceof ArrayType arrayType) {
            return new ArrayType(coerceType(arrayType.getElementType()));
        }
        if (type instanceof MapType mapType) {
            return new MapType(coerceType(mapType.getKeyType()), coerceType(mapType.getValueType()), typeManager.getTypeOperators());
        }
        if (type instanceof RowType rowType) {
            return RowType.from(rowType.getFields().stream()
                    .map(field -> new RowType.Field(field.getName(), coerceType(field.getType())))
                    .collect(toImmutableList()));
        }
        return type;
    }

    @Override
    public SchemaTableName getTableName(ConnectorSession session, ConnectorTableHandle table)
    {
        if (table instanceof CorruptedDeltaLakeTableHandle corruptedTableHandle) {
            return corruptedTableHandle.schemaTableName();
        }
        return ((DeltaLakeTableHandle) table).getSchemaTableName();
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        DeltaLakeTableHandle tableHandle = checkValidTableHandle(table);
        // This method does not calculate column metadata for the projected columns
        checkArgument(tableHandle.getProjectedColumns().isEmpty(), "Unexpected projected columns");
        MetadataEntry metadataEntry = tableHandle.getMetadataEntry();
        ProtocolEntry protocolEntry = tableHandle.getProtocolEntry();

        List<ColumnMetadata> columns = getTableColumnMetadata(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry());
        DeltaLakeTable deltaTable = DeltaLakeTable.builder(metadataEntry, protocolEntry).build();

        ImmutableMap.Builder<String, Object> properties = ImmutableMap.<String, Object>builder()
                .put(LOCATION_PROPERTY, tableHandle.getLocation());
        List<String> partitionColumnNames = metadataEntry.getLowercasePartitionColumns();
        if (!partitionColumnNames.isEmpty()) {
            properties.put(PARTITIONED_BY_PROPERTY, partitionColumnNames);
        }

        Optional<Long> checkpointInterval = metadataEntry.getCheckpointInterval();
        checkpointInterval.ifPresent(value -> properties.put(CHECKPOINT_INTERVAL_PROPERTY, value));

        changeDataFeedEnabled(metadataEntry, protocolEntry)
                .ifPresent(value -> properties.put(CHANGE_DATA_FEED_ENABLED_PROPERTY, value));

        if (isDeletionVectorEnabled(metadataEntry, protocolEntry)) {
            properties.put(DELETION_VECTORS_ENABLED_PROPERTY, true);
        }

        if (isRandomizeFilePrefixesEnabled(metadataEntry)) {
            properties.put(OBJECT_STORE_LAYOUT_ENABLED_PROPERTY, true);
        }

        ColumnMappingMode columnMappingMode = getColumnMappingMode(metadataEntry, protocolEntry);
        if (columnMappingMode != NONE) {
            properties.put(COLUMN_MAPPING_MODE_PROPERTY, columnMappingMode.name());
        }

        return new ConnectorTableMetadata(
                tableHandle.getSchemaTableName(),
                columns,
                properties.buildOrThrow(),
                Optional.ofNullable(metadataEntry.getDescription()),
                deltaTable.constraints().stream()
                        .map(constraint -> {
                            try {
                                return SparkExpressionParser.toTrinoExpression(constraint);
                            }
                            catch (ParsingException e) {
                                return CHECK_CONSTRAINT_CONVERT_FAIL_EXPRESSION;
                            }
                        })
                        .collect(toImmutableList()));
    }

    private List<ColumnMetadata> getTableColumnMetadata(MetadataEntry metadataEntry, ProtocolEntry protocolEntry)
    {
        DeltaLakeTable deltaTable = DeltaLakeTable.builder(metadataEntry, protocolEntry).build();
        return getColumns(metadataEntry, protocolEntry).stream()
                .map(column -> getColumnMetadata(deltaTable, column))
                .collect(toImmutableList());
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        return streamTables(session, schemaName)
                .map(TableInfo::tableName)
                .collect(toImmutableList());
    }

    @Override
    public Map<SchemaTableName, RelationType> getRelationTypes(ConnectorSession session, Optional<String> schemaName)
    {
        return streamTables(session, schemaName)
                .collect(toImmutableMap(TableInfo::tableName, this::resolveRelationType, (_, second) -> second));
    }

    private Stream<TableInfo> streamTables(ConnectorSession session, Optional<String> optionalSchemaName)
    {
        List<Callable<List<TableInfo>>> tasks = optionalSchemaName.map(List::of)
                .orElseGet(() -> listSchemaNames(session))
                .stream()
                .map(schemaName -> (Callable<List<TableInfo>>) () -> metastore.getAllTables(schemaName))
                .collect(toImmutableList());
        try {
            return processWithAdditionalThreads(tasks, metadataFetchingExecutor).stream()
                    .flatMap(Collection::stream);
        }
        catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        }
    }

    private RelationType resolveRelationType(TableInfo tableInfo)
    {
        if (tableInfo.extendedRelationType() == TableInfo.ExtendedRelationType.TRINO_VIEW) {
            return RelationType.VIEW;
        }
        return RelationType.TABLE;
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        DeltaLakeTableHandle table = checkValidTableHandle(tableHandle);
        return table.getProjectedColumns()
                .map(projectColumns -> (Collection<DeltaLakeColumnHandle>) projectColumns)
                .orElseGet(() -> getColumns(table.getMetadataEntry(), table.getProtocolEntry())).stream()
                // This method does not calculate column name for the projected columns
                .peek(handle -> checkArgument(handle.isBaseColumn(), "Unsupported projected column: %s", handle))
                .collect(toImmutableMap(DeltaLakeColumnHandle::baseColumnName, identity()));
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) tableHandle;
        DeltaLakeTable deltaTable = DeltaLakeTable.builder(table.getMetadataEntry(), table.getProtocolEntry()).build();
        return getColumnMetadata(deltaTable, (DeltaLakeColumnHandle) columnHandle);
    }

    private static ColumnMetadata getColumnMetadata(DeltaLakeTable deltaTable, DeltaLakeColumnHandle column)
    {
        if (column.projectionInfo().isPresent() || column.columnType() == SYNTHESIZED) {
            return getColumnMetadata(column, Optional.empty(), true, Optional.empty());
        }
        DeltaLakeColumn deltaColumn = deltaTable.findColumn(column.baseColumnName());
        return getColumnMetadata(
                column,
                deltaColumn.comment(),
                deltaColumn.nullable(),
                deltaColumn.generationExpression());
    }

    /**
     * Provides partitioning scheme of table for query planner to decide how to
     * write to multiple partitions.
     */
    @Override
    public Optional<ConnectorTableLayout> getNewTableLayout(ConnectorSession session, ConnectorTableMetadata tableMetadata)
    {
        validateTableColumns(tableMetadata);

        List<String> partitionColumnNames = getPartitionedBy(tableMetadata.getProperties());

        if (partitionColumnNames.isEmpty()) {
            return Optional.empty();
        }

        return Optional.of(new ConnectorTableLayout(partitionColumnNames));
    }

    @Override
    public Optional<ConnectorTableLayout> getInsertLayout(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        DeltaLakeTableHandle deltaLakeTableHandle = (DeltaLakeTableHandle) tableHandle;
        List<String> partitionColumnNames = deltaLakeTableHandle.getMetadataEntry().getLowercasePartitionColumns();

        if (partitionColumnNames.isEmpty()) {
            return Optional.empty();
        }

        return Optional.of(new ConnectorTableLayout(partitionColumnNames));
    }

    @Override
    public Iterator<RelationCommentMetadata> streamRelationComments(ConnectorSession session, Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Map<SchemaTableName, ConnectorViewDefinition> viewDefinitions = getViews(session, schemaName);
        ImmutableList.Builder<RelationCommentMetadata> commentMetadataBuilder = ImmutableList.builderWithExpectedSize(viewDefinitions.size());
        ImmutableSet.Builder<SchemaTableName> viewNamesBuilder = ImmutableSet.builderWithExpectedSize(viewDefinitions.size());
        for (Entry<SchemaTableName, ConnectorViewDefinition> viewDefinitionEntry : viewDefinitions.entrySet()) {
            RelationCommentMetadata relationCommentMetadata = RelationCommentMetadata.forRelation(viewDefinitionEntry.getKey(), viewDefinitionEntry.getValue().getComment());
            commentMetadataBuilder.add(relationCommentMetadata);
            viewNamesBuilder.add(relationCommentMetadata.name());
        }
        List<RelationCommentMetadata> views = commentMetadataBuilder.build();
        Set<SchemaTableName> viewNames = viewNamesBuilder.build();

        Stream<RelationCommentMetadata> tables = listTables(session, schemaName).stream()
                .filter(tableName -> !viewNames.contains(tableName))
                .collect(collectingAndThen(toUnmodifiableSet(), relationFilter)).stream()
                .map(tableName -> getRelationCommentMetadata(session, tableName))
                .filter(Objects::nonNull);

        Set<SchemaTableName> availableViews = relationFilter.apply(viewNames);
        return Streams.concat(views.stream().filter(commentMetadata -> availableViews.contains(commentMetadata.name())), tables)
                .iterator();
    }

    private RelationCommentMetadata getRelationCommentMetadata(ConnectorSession session, SchemaTableName tableName)
    {
        if (redirectTable(session, tableName).isPresent()) {
            return RelationCommentMetadata.forRedirectedTable(tableName);
        }

        try {
            Optional<Table> metastoreTable = metastore.getRawMetastoreTable(tableName.getSchemaName(), tableName.getTableName());
            if (metastoreTable.isEmpty()) {
                // this may happen when table is being deleted concurrently
                return null;
            }

            Table table = metastoreTable.get();
            verifyDeltaLakeTable(table);

            DeltaMetastoreTable deltaMetastoreTable = convertToDeltaMetastoreTable(table);
            String tableLocation = deltaMetastoreTable.location();
            Optional<DeltaLakeTableCredentials> deltaTableCredentials = getTableCredentials(deltaMetastoreTable);
            TrinoFileSystem fileSystem = fileSystemFactory.create(session, deltaTableCredentials);
            if (canUseTableParametersFromMetastore(session, fileSystem, table, tableLocation)) {
                // Don't check TABLE_COMMENT existence because it's not stored in case of null comment
                return RelationCommentMetadata.forRelation(tableName, Optional.ofNullable(table.getParameters().get(TABLE_COMMENT)));
            }

            TableSnapshot snapshot = getSnapshot(session, deltaMetastoreTable, Optional.empty());
            MetadataEntry metadata = transactionLogAccess.getMetadataEntry(session, fileSystem, snapshot);
            enqueueUpdateInfo(session, table.getDatabaseName(), table.getTableName(), snapshot.getVersion(), metadata.getSchemaString(), Optional.ofNullable(metadata.getDescription()));
            return RelationCommentMetadata.forRelation(tableName, Optional.ofNullable(metadata.getDescription()));
        }
        catch (RuntimeException e) {
            boolean suppressed = false;
            if (e instanceof TrinoException trinoException) {
                ErrorCode errorCode = trinoException.getErrorCode();
                suppressed = errorCode.equals(UNSUPPORTED_TABLE_TYPE.toErrorCode()) ||
                        // e.g. table deleted concurrently
                        errorCode.equals(TABLE_NOT_FOUND.toErrorCode()) ||
                        errorCode.equals(NOT_FOUND.toErrorCode()) ||
                        // e.g. Delta table being deleted concurrently resulting in failure to load metadata from filesystem
                        errorCode.getType() == EXTERNAL;
            }
            if (suppressed) {
                LOG.debug("Failed to get metadata for table: %s", tableName);
            }
            else {
                // getTableHandle or getTableMetadata failed call may fail if table disappeared during listing or is unsupported
                LOG.warn("Failed to get metadata for table: %s", tableName);
            }
            // Since the getTableHandle did not return null (i.e. succeeded or failed), we assume the table would be returned by listTables
            return RelationCommentMetadata.forRelation(tableName, Optional.empty());
        }
    }

    private static boolean canUseTableParametersFromMetastore(ConnectorSession session, TrinoFileSystem fileSystem, Table table, String tableLocation)
    {
        if (!isStoreTableMetadataInMetastoreEnabled(session)) {
            return false;
        }

        return getLastTransactionVersion(table)
                .map(version -> isLatestVersion(fileSystem, tableLocation, version))
                .orElse(false);
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
    {
        throw new UnsupportedOperationException("The deprecated listTableColumns is not supported because streamTableColumns is implemented instead");
    }

    @Override
    public Iterator<TableColumnsMetadata> streamTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
    {
        throw new UnsupportedOperationException("The deprecated streamTableColumns is not supported because streamRelationColumns is implemented instead");
    }

    @Override
    public Iterator<RelationColumnsMetadata> streamRelationColumns(
            ConnectorSession session,
            Optional<String> schemaName,
            UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Map<SchemaTableName, RelationColumnsMetadata> relationColumns = new HashMap<>();

        for (SchemaTableName tableName : listTables(session, schemaName)) {
            try {
                if (redirectTable(session, tableName).isPresent()) {
                    // put "redirect marker" for current table
                    relationColumns.put(tableName, RelationColumnsMetadata.forRedirectedTable(tableName));
                    continue;
                }

                Optional<Table> metastoreTable = metastore.getRawMetastoreTable(tableName.getSchemaName(), tableName.getTableName());
                if (metastoreTable.isEmpty()) {
                    // this may happen when table is being deleted concurrently,
                    continue;
                }

                Table table = metastoreTable.get();
                verifyDeltaLakeTable(table);

                String tableLocation = HiveMetastoreBackedDeltaLakeMetastore.getTableLocation(table);
                DeltaMetastoreTable deltaMetastoreTable = convertToDeltaMetastoreTable(table);
                Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(deltaMetastoreTable);
                TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
                if (containsSchemaString(table) && canUseTableParametersFromMetastore(session, fileSystem, table, tableLocation)) {
                    List<ColumnMetadata> columnsMetadata = metadataScheduler.getColumnsMetadata(table);
                    relationColumns.put(tableName, RelationColumnsMetadata.forTable(tableName, columnsMetadata));
                    continue;
                }

                TransactionLogReader transactionLogReader = transactionLogReaderFactory.createReader(deltaMetastoreTable, tableCredentials);
                TableSnapshot snapshot = transactionLogAccess.loadSnapshot(session, transactionLogReader, tableName, tableLocation, Optional.empty(), tableCredentials);
                MetadataEntry metadata = transactionLogAccess.getMetadataEntry(session, fileSystem, snapshot);
                ProtocolEntry protocol = transactionLogAccess.getProtocolEntry(session, fileSystem, snapshot);
                List<ColumnMetadata> columnMetadata = getTableColumnMetadata(metadata, protocol);
                enqueueUpdateInfo(session, table.getDatabaseName(), table.getTableName(), snapshot.getVersion(), metadata.getSchemaString(), Optional.ofNullable(metadata.getDescription()));
                relationColumns.put(tableName, RelationColumnsMetadata.forTable(tableName, columnMetadata));
            }
            catch (NotADeltaLakeTableException | IOException _) {
                // this indicates that the table is not a Delta Lake table or the table files are temporarily inaccessible
                // safe to ignore and skip this table.
            }
            catch (RuntimeException e) {
                // this may happen when table is being deleted concurrently, it still exists in metastore but TL is no longer present
                // there can be several different exceptions thrown this is why all RTE are caught and ignored here
                LOG.debug(e, "Ignored exception when trying to list columns from %s", tableName);
            }
        }

        for (Entry<SchemaTableName, ConnectorViewDefinition> entry : getViews(session, schemaName).entrySet()) {
            relationColumns.put(entry.getKey(), RelationColumnsMetadata.forView(entry.getKey(), entry.getValue().getColumns()));
        }

        for (Entry<SchemaTableName, ConnectorMaterializedViewDefinition> entry : getMaterializedViews(session, schemaName).entrySet()) {
            relationColumns.put(entry.getKey(), RelationColumnsMetadata.forMaterializedView(entry.getKey(), entry.getValue().getColumns()));
        }

        return relationFilter.apply(relationColumns.keySet()).stream()
                .map(relationColumns::get)
                .iterator();
    }

    private static boolean isLatestVersion(TrinoFileSystem fileSystem, String tableLocation, long version)
    {
        String transactionLogDir = getTransactionLogDir(tableLocation);
        Location transactionLogJsonEntryPath = getTransactionLogJsonEntryPath(transactionLogDir, version);
        Location nextTransactionLogJsonEntryPath = getTransactionLogJsonEntryPath(transactionLogDir, version + 1);
        try {
            return !fileSystem.newInputFile(nextTransactionLogJsonEntryPath).exists() &&
                    fileSystem.newInputFile(transactionLogJsonEntryPath).exists();
        }
        catch (IOException e) {
            LOG.debug(e, "Failed to check table location: %s", tableLocation);
            return false;
        }
    }

    private List<DeltaLakeColumnHandle> getColumns(MetadataEntry deltaMetadata, ProtocolEntry protocolEntry)
    {
        ImmutableList.Builder<DeltaLakeColumnHandle> columns = ImmutableList.builder();
        extractSchema(deltaMetadata, protocolEntry, typeManager).stream()
                .map(column -> toColumnHandle(column.name(), column.type(), column.fieldId(), column.physicalName(), column.physicalColumnType(), deltaMetadata.getLowercasePartitionColumns()))
                .forEach(columns::add);
        columns.add(pathColumnHandle());
        columns.add(fileSizeColumnHandle());
        columns.add(fileModifiedTimeColumnHandle());
        return columns.build();
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        DeltaLakeTableHandle handle = checkValidTableHandle(tableHandle);
        if (!isTableStatisticsEnabled(session)) {
            return TableStatistics.empty();
        }
        return tableStatisticsProvider.getTableStatistics(session, handle, getSnapshot(session, handle), getTableCredentials(handle.toCredentialsHandle()));
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties, TrinoPrincipal owner)
    {
        Optional<String> location = DeltaLakeSchemaProperties.getLocation(properties).map(locationUri -> {
            try {
                fileSystemFactory.create(session, locationUri).directoryExists(Location.of(locationUri));
            }
            catch (IOException | IllegalArgumentException e) {
                throw new TrinoException(INVALID_SCHEMA_PROPERTY, "Invalid location URI: " + locationUri, e);
            }
            return locationUri;
        });

        String queryId = session.getQueryId();

        Database database = Database.builder()
                .setDatabaseName(schemaName)
                .setLocation(location)
                .setOwnerType(Optional.of(owner.getType()))
                .setOwnerName(Optional.of(owner.getPrincipalName()))
                .setParameters(ImmutableMap.of(TRINO_QUERY_ID_NAME, queryId))
                .build();

        // Ensure the database has queryId set. This is relied on for exception handling
        verify(getQueryId(database).orElseThrow(() -> new IllegalArgumentException("Query id is not present")).equals(queryId),
                "Database '%s' does not have correct query id set",
                database.getDatabaseName());

        metastore.createDatabase(database);
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
    {
        if (cascade) {
            Set<SchemaTableName> viewNames = ImmutableSet.copyOf(listViews(session, Optional.of(schemaName)));
            // Check all tables before anything is dropped
            ImmutableList.Builder<LocatedTableHandle> tables = ImmutableList.builder();
            for (SchemaTableName tableName : listTables(session, Optional.of(schemaName))) {
                // The listed tables include the views
                if (viewNames.contains(tableName)) {
                    continue;
                }
                LocatedTableHandle table = getTableHandle(session, tableName, Optional.empty(), Optional.empty());
                if (table == null) {
                    LOG.debug("Table disappeared during DROP SCHEMA CASCADE: %s", tableName);
                    continue;
                }
                checkDroppable(table);
                tables.add(table);
            }
            for (SchemaTableName viewName : viewNames) {
                try {
                    dropView(session, viewName);
                }
                catch (ViewNotFoundException e) {
                    LOG.debug("View disappeared during DROP SCHEMA CASCADE: %s", viewName);
                }
            }
            for (LocatedTableHandle table : tables.build()) {
                try {
                    dropTable(session, table);
                }
                catch (TableNotFoundException e) {
                    LOG.debug("Table disappeared during DROP SCHEMA CASCADE: %s", table.schemaTableName());
                }
            }
        }

        Optional<String> location = metastore.getDatabase(schemaName)
                .orElseThrow(() -> new SchemaNotFoundException(schemaName))
                .getLocation();

        // If we see files in the schema location, don't delete it.
        // If we see no files or can't see the location at all, use fallback.
        boolean deleteData = location.map(path -> {
            try {
                return !fileSystemFactory.create(session, path).listFiles(Location.of(path)).hasNext();
            }
            catch (IOException | RuntimeException e) {
                LOG.warn(e, "Could not check schema directory '%s'", path);
                return deleteSchemaLocationsFallback;
            }
        }).orElse(deleteSchemaLocationsFallback);

        metastore.dropDatabase(schemaName, deleteData);
    }

    @Override
    public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, SaveMode saveMode)
    {
        SchemaTableName schemaTableName = tableMetadata.getTable();
        String schemaName = schemaTableName.getSchemaName();
        String tableName = schemaTableName.getTableName();

        Database schema = metastore.getDatabase(schemaName).orElseThrow(() -> new SchemaNotFoundException(schemaName));

        boolean external = true;
        String location = getLocation(tableMetadata.getProperties());
        ConnectorTableHandle connectorTableHandle = getTableHandle(session, tableMetadata.getTable(), Optional.empty(), Optional.empty());
        DeltaLakeTableHandle tableHandle = null;
        if (connectorTableHandle != null) {
            tableHandle = checkValidTableHandle(connectorTableHandle);
        }
        boolean replaceExistingTable = tableHandle != null && saveMode == SaveMode.REPLACE;
        if (replaceExistingTable) {
            ConnectorTableMetadata existingTableMetadata = getTableMetadata(session, tableHandle);
            validateTableForReplaceOperation(tableHandle, existingTableMetadata, tableMetadata);

            String currentLocation = getLocation(existingTableMetadata.getProperties());
            if (location != null && !areDirectoryLocationsEquivalent(Location.of(location), Location.of(currentLocation))) {
                throw new TrinoException(GENERIC_USER_ERROR, format("The provided location '%s' does not match the existing table location '%s'", location, currentLocation));
            }
            location = currentLocation;
            external = !tableHandle.tableType().isManaged();
        }

        if (location == null) {
            location = getTableLocation(schema, tableName);
            checkPathContainsNoFiles(fileSystemFactory.create(session, location), Location.of(location));
            external = false;
        }
        long commitVersion = 0;
        Location deltaLogDirectory = Location.of(getTransactionLogDir(location));
        Optional<Long> checkpointInterval = getCheckpointInterval(tableMetadata.getProperties());
        Optional<Boolean> changeDataFeedEnabled = getChangeDataFeedEnabled(tableMetadata.getProperties());
        ColumnMappingMode columnMappingMode = getColumnMappingMode(tableMetadata.getProperties());
        boolean deletionVectorsEnabled = getDeletionVectorsEnabled(tableMetadata.getProperties());
        boolean objectStoreLayoutEnabled = getObjectStoreLayoutEnabled(tableMetadata.getProperties());
        AtomicInteger fieldId = new AtomicInteger();

        validateTableColumns(tableMetadata);
        DeltaLakeTable.Builder deltaTable = DeltaLakeTable.builder();
        for (ColumnMetadata column : tableMetadata.getColumns()) {
            deltaTable.addColumn(
                    column.getName(),
                    serializeColumnType(columnMappingMode, fieldId, column.getType()),
                    column.isNullable(),
                    column.getComment(),
                    generateColumnMetadata(columnMappingMode, fieldId));
        }

        OptionalInt maxFieldId = OptionalInt.empty();
        if (columnMappingMode == ID || columnMappingMode == NAME) {
            maxFieldId = OptionalInt.of(fieldId.get());
        }

        String schemaString = serializeSchemaAsJson(deltaTable.build());
        try {
            TrinoFileSystem fileSystem = fileSystemFactory.create(session, location);
            boolean transactionLogFileExists = fileSystem.listFiles(deltaLogDirectory).hasNext();

            if (!replaceExistingTable && transactionLogFileExists) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Using CREATE [OR REPLACE] TABLE with an existing table content is disallowed, instead use the system.register_table() procedure.");
            }
            else {
                TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.newWriterWithoutTransactionIsolation(session, location, getTableCredentials(VendedCredentialsHandle.empty(location)));
                ProtocolEntry protocolEntry;
                if (replaceExistingTable) {
                    commitVersion = getMandatoryCurrentVersion(fileSystem, location, tableHandle.getReadVersion()) + 1;
                    Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(tableHandle.toCredentialsHandle());
                    transactionLogWriter = transactionLogWriterFactory.createWriter(session, tableHandle, tableCredentials);
                    try (Stream<AddFileEntry> activeFiles = transactionLogAccess.getActiveFiles(session, tableHandle, tableCredentials, getSnapshot(session, tableHandle))) {
                        Iterator<AddFileEntry> addFileEntryIterator = activeFiles.iterator();
                        while (addFileEntryIterator.hasNext()) {
                            long writeTimestamp = Instant.now().toEpochMilli();
                            AddFileEntry addFileEntry = addFileEntryIterator.next();
                            transactionLogWriter.appendRemoveFileEntry(new RemoveFileEntry(addFileEntry.getPath(), addFileEntry.getPartitionValues(), writeTimestamp, true, addFileEntry.getDeletionVector()));
                        }
                    }
                    protocolEntry = protocolEntryForTable(ProtocolEntry.builder(tableHandle.getProtocolEntry()), tableMetadata);
                    statisticsAccess.deleteExtendedStatistics(session, schemaTableName, location, tableCredentials);
                }
                else {
                    setRollback(() -> deleteRecursivelyIfExists(fileSystem, deltaLogDirectory));
                    protocolEntry = protocolEntryForTable(ProtocolEntry.builder(DEFAULT_READER_VERSION, DEFAULT_WRITER_VERSION), tableMetadata);
                }

                Map<String, String> configuration = configurationForNewTable(checkpointInterval, changeDataFeedEnabled, deletionVectorsEnabled, objectStoreLayoutEnabled, columnMappingMode, maxFieldId);
                MetadataEntry metadataEntry = MetadataEntry.builder()
                        .setDescription(tableMetadata.getComment())
                        .setSchemaString(serializeSchemaAsJson(deltaTable.build()))
                        .setPartitionColumns(getPartitionedBy(tableMetadata.getProperties()))
                        .setConfiguration(configuration)
                        .build();
                appendTableEntries(
                        commitVersion,
                        transactionLogWriter,
                        saveMode == SaveMode.REPLACE ? CREATE_OR_REPLACE_TABLE_OPERATION : CREATE_TABLE_OPERATION,
                        session,
                        protocolEntry,
                        metadataEntry);

                transactionLogWriter.flush();

                if (replaceExistingTable) {
                    List<DeltaLakeColumnHandle> existingColumns = getColumns(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry());
                    List<DeltaLakeColumnHandle> newColumns = getColumns(metadataEntry, protocolEntry);
                    Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(tableHandle.toCredentialsHandle());
                    writeCheckpointIfNeeded(session, schemaTableName, location, tableCredentials, tableHandle.getReadVersion(), checkpointInterval, commitVersion, Optional.of(existingColumns), Optional.of(newColumns));
                }
            }
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Unable to access file system for: " + location, e);
        }

        Table table = buildTable(session, schemaTableName, location, external, tableMetadata.getComment(), commitVersion, schemaString);

        PrincipalPrivileges principalPrivileges = buildInitialPrivilegeSet(table.getOwner().orElseThrow());
        // As a precaution, clear the caches
        statisticsAccess.invalidateCache(schemaTableName, Optional.of(location));
        tableStatisticsProvider.invalidateCache(schemaTableName, Optional.of(location));
        transactionLogAccess.invalidateCache(schemaTableName, Optional.of(location));
        if (replaceExistingTable) {
            metastore.replaceTable(table, principalPrivileges);
        }
        else {
            metastore.createTable(table, principalPrivileges);
        }
    }

    public Table buildTable(ConnectorSession session, SchemaTableName schemaTableName, String location, boolean isExternal, Optional<String> tableComment, long version, String schemaString)
    {
        Table.Builder tableBuilder = Table.builder()
                .setDatabaseName(schemaTableName.getSchemaName())
                .setTableName(schemaTableName.getTableName())
                .setOwner(Optional.of(session.getUser()))
                .setTableType(isExternal ? EXTERNAL_TABLE.name() : MANAGED_TABLE.name())
                .setDataColumns(DUMMY_DATA_COLUMNS)
                .setParameters(deltaTableProperties(session, location, isExternal, tableComment, version, schemaString));

        setDeltaStorageFormat(tableBuilder, location);
        return tableBuilder.build();
    }

    private Map<String, String> deltaTableProperties(ConnectorSession session, String location, boolean external, Optional<String> tableComment, long version, String schemaString)
    {
        ImmutableMap.Builder<String, String> properties = ImmutableMap.<String, String>builder()
                .put(TRINO_QUERY_ID_NAME, session.getQueryId())
                .put(LOCATION_PROPERTY, location)
                .put(TABLE_PROVIDER_PROPERTY, TABLE_PROVIDER_VALUE)
                // Set bogus table stats to prevent Hive 3.x from gathering these stats at table creation.
                // These stats are not useful by themselves and can take a long time to collect when creating a
                // table over a large data set.
                .put("numFiles", "-1")
                .put("totalSize", "-1");

        if (external) {
            // Mimicking the behavior of the Hive connector which sets both `Table#setTableType` and the "EXTERNAL" table property
            properties.put("EXTERNAL", "TRUE");
        }
        if (metadataScheduler.canStoreTableMetadata(session, schemaString, tableComment)) {
            properties.putAll(tableMetadataParameters(version, schemaString, tableComment));
        }
        return properties.buildOrThrow();
    }

    private static void setDeltaStorageFormat(Table.Builder tableBuilder, String location)
    {
        tableBuilder.getStorageBuilder()
                // this mimics what Databricks is doing when creating a Delta table in the Hive metastore
                .setStorageFormat(DELTA_STORAGE_FORMAT)
                .setSerdeParameters(ImmutableMap.of(PATH_PROPERTY, location))
                .setLocation(location);
    }

    @Override
    public DeltaLakeOutputTableHandle beginCreateTable(
            ConnectorSession session,
            ConnectorTableMetadata tableMetadata,
            Optional<ConnectorTableLayout> layout,
            RetryMode retryMode,
            boolean replace)
    {
        validateTableColumns(tableMetadata);

        SchemaTableName schemaTableName = tableMetadata.getTable();
        String schemaName = schemaTableName.getSchemaName();
        String tableName = schemaTableName.getTableName();

        Database schema = metastore.getDatabase(schemaName).orElseThrow(() -> new SchemaNotFoundException(schemaName));

        ConnectorTableHandle connectorTableHandle = getTableHandle(session, tableMetadata.getTable(), Optional.empty(), Optional.empty());
        DeltaLakeTableHandle handle = null;
        if (connectorTableHandle != null) {
            handle = checkValidTableHandle(connectorTableHandle);
        }
        List<String> partitionedBy = getPartitionedBy(tableMetadata.getProperties());
        boolean objectStoreLayoutEnabled = getObjectStoreLayoutEnabled(tableMetadata.getProperties());

        boolean replaceExistingTable = handle != null && replace;

        boolean external = true;
        String location = getLocation(tableMetadata.getProperties());
        if (replaceExistingTable) {
            ConnectorTableMetadata existingTableMetadata = getTableMetadata(session, handle);
            validateTableForReplaceOperation(handle, existingTableMetadata, tableMetadata);

            String currentLocation = getLocation(existingTableMetadata.getProperties());
            if (location != null && !areDirectoryLocationsEquivalent(Location.of(location), Location.of(currentLocation))) {
                throw new TrinoException(GENERIC_USER_ERROR, format("The provided location '%s' does not match the existing table location '%s'", location, currentLocation));
            }
            location = currentLocation;
            external = !handle.tableType().isManaged();
        }
        if (location == null) {
            location = getTableLocation(schema, tableName);
            external = false;
        }

        ColumnMappingMode columnMappingMode = getColumnMappingMode(tableMetadata.getProperties());
        AtomicInteger fieldId = new AtomicInteger();

        Location finalLocation = Location.of(location);

        boolean usePhysicalName = columnMappingMode == ID || columnMappingMode == NAME;
        int columnSize = tableMetadata.getColumns().size();
        DeltaLakeTable.Builder deltaTable = DeltaLakeTable.builder();
        ImmutableList.Builder<DeltaLakeColumnHandle> columnHandles = ImmutableList.builderWithExpectedSize(columnSize);
        for (ColumnMetadata column : tableMetadata.getColumns()) {
            Object serializedType = serializeColumnType(columnMappingMode, fieldId, column.getType());
            Type physicalType;
            try {
                physicalType = deserializeType(typeManager, serializedType, usePhysicalName);
            }
            catch (UnsupportedTypeException e) {
                throw new TrinoException(NOT_SUPPORTED, "Unsupported type: " + column.getType());
            }

            OptionalInt id;
            String physicalName;
            Map<String, Object> columnMetadata;
            switch (columnMappingMode) {
                case NONE -> {
                    id = OptionalInt.empty();
                    physicalName = column.getName();
                    columnMetadata = ImmutableMap.of();
                }
                case ID, NAME -> {
                    columnMetadata = generateColumnMetadata(columnMappingMode, fieldId);
                    id = OptionalInt.of(fieldId.get());
                    physicalName = (String) columnMetadata.get(COLUMN_MAPPING_PHYSICAL_NAME_CONFIGURATION_KEY);
                }
                default -> throw new IllegalArgumentException("Unexpected column mapping mode: " + columnMappingMode);
            }
            columnHandles.add(toColumnHandle(column.getName(), column.getType(), id, physicalName, physicalType, partitionedBy));
            deltaTable.addColumn(column.getName(), serializedType, column.isNullable(), column.getComment(), columnMetadata);
        }

        OptionalInt maxFieldId = OptionalInt.empty();
        if (columnMappingMode == ID || columnMappingMode == NAME) {
            maxFieldId = OptionalInt.of(fieldId.get());
        }

        OptionalLong readVersion = OptionalLong.empty();
        ProtocolEntry protocolEntry;
        Optional<List<DeltaLakeColumnHandle>> existingColumns = Optional.empty();

        if (replaceExistingTable) {
            protocolEntry = protocolEntryForTable(ProtocolEntry.builder(handle.getProtocolEntry()), tableMetadata);
            readVersion = OptionalLong.of(handle.getReadVersion());
            existingColumns = Optional.of(getColumns(handle.getMetadataEntry(), handle.getProtocolEntry()));
        }
        else {
            TrinoFileSystem fileSystem = fileSystemFactory.create(session, location);
            checkPathContainsNoFiles(fileSystem, finalLocation);
            setRollback(() -> deleteRecursivelyIfExists(fileSystem, finalLocation));
            protocolEntry = protocolEntryForTable(ProtocolEntry.builder(DEFAULT_READER_VERSION, DEFAULT_WRITER_VERSION), tableMetadata);
        }

        return new DeltaLakeOutputTableHandle(
                schemaName,
                tableName,
                columnHandles.build(),
                location,
                getCheckpointInterval(tableMetadata.getProperties()),
                external,
                tableMetadata.getComment(),
                getChangeDataFeedEnabled(tableMetadata.getProperties()),
                getDeletionVectorsEnabled(tableMetadata.getProperties()),
                objectStoreLayoutEnabled,
                serializeSchemaAsJson(deltaTable.build()),
                columnMappingMode,
                maxFieldId,
                replace,
                existingColumns,
                readVersion,
                protocolEntry);
    }

    private Optional<String> getSchemaLocation(Database database)
    {
        Optional<String> schemaLocation = database.getLocation();
        if (schemaLocation.isEmpty() || schemaLocation.get().isEmpty()) {
            return Optional.empty();
        }

        return schemaLocation;
    }

    private String getTableLocation(Database schema, String tableName)
    {
        String schemaLocation = getSchemaLocation(schema)
                .orElseThrow(() -> new TrinoException(NOT_SUPPORTED, "The 'location' property must be specified either for the table or the schema"));
        String tableNameLocationComponent = escapeTableName(tableName);
        if (useUniqueTableLocation) {
            tableNameLocationComponent += "-" + randomUUID().toString().replace("-", "");
        }
        return appendPath(schemaLocation, tableNameLocationComponent);
    }

    private void checkPathContainsNoFiles(TrinoFileSystem fileSystem, Location targetPath)
    {
        try {
            if (fileSystem.listFiles(targetPath).hasNext()) {
                throw new TrinoException(NOT_SUPPORTED, "Target location cannot contain any files: " + targetPath);
            }
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Unable to access file system for: " + targetPath, e);
        }
    }

    private void validateTableColumns(ConnectorTableMetadata tableMetadata)
    {
        checkPartitionColumns(tableMetadata.getColumns(), getPartitionedBy(tableMetadata.getProperties()));
        checkColumnTypes(tableMetadata.getColumns());
        if (getChangeDataFeedEnabled(tableMetadata.getProperties()).orElse(false)) {
            Set<String> conflicts = Sets.intersection(tableMetadata.getColumns().stream().map(ColumnMetadata::getName).collect(toImmutableSet()), CHANGE_DATA_FEED_COLUMN_NAMES);
            if (!conflicts.isEmpty()) {
                throw new TrinoException(NOT_SUPPORTED, "Unable to use %s when change data feed is enabled".formatted(conflicts));
            }
        }
    }

    private void validateTableForReplaceOperation(DeltaLakeTableHandle tableHandle, ConnectorTableMetadata existingTableMetadata, ConnectorTableMetadata newTableMetadata)
    {
        // Replace keeps the table's existing protocol, so the existing table must be writable
        checkWriteSupported(tableHandle);

        if (isAppendOnly(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry())) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot replace a table when '" + APPEND_ONLY_CONFIGURATION_KEY + "' is set to true");
        }

        if (getChangeDataFeedEnabled(existingTableMetadata.getProperties()).orElse(false) ||
                getChangeDataFeedEnabled(newTableMetadata.getProperties()).orElse(false)) {
            throw new TrinoException(NOT_SUPPORTED, "CREATE OR REPLACE is not supported for tables with change data feed enabled");
        }
    }

    private static void checkPartitionColumns(List<ColumnMetadata> columns, List<String> partitionColumnNames)
    {
        Set<String> columnNames = columns.stream()
                .map(ColumnMetadata::getName)
                .collect(toImmutableSet());
        List<String> invalidPartitionNames = partitionColumnNames.stream()
                .filter(partitionColumnName -> !columnNames.contains(partitionColumnName))
                .collect(toImmutableList());

        columns.stream()
                .filter(column -> partitionColumnNames.contains(column.getName()))
                .filter(column -> isStructural(column.getType()) || column.getType().equals(VARBINARY) || column.getType().equals(VARIANT))
                .findFirst()
                .ifPresent(column -> {
                    throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Unsupported partition column type: " + column.getType().getDisplayName());
                });

        if (!invalidPartitionNames.isEmpty()) {
            throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Table property 'partitioned_by' contained column names which do not exist: " + invalidPartitionNames);
        }
        if (columns.size() == partitionColumnNames.size()) {
            throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Using all columns for partition columns is unsupported");
        }
    }

    private void checkColumnTypes(List<ColumnMetadata> columnMetadata)
    {
        for (ColumnMetadata column : columnMetadata) {
            Type type = column.getType();
            validateType(type);
        }
    }

    private static void deleteRecursivelyIfExists(TrinoFileSystem fileSystem, Location path)
    {
        try {
            fileSystem.deleteDirectory(path);
        }
        catch (IOException e) {
            LOG.warn(e, "IOException while trying to delete '%s'", path);
        }
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishCreateTable(
            ConnectorSession session,
            ConnectorOutputTableHandle tableHandle,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        DeltaLakeOutputTableHandle handle = (DeltaLakeOutputTableHandle) tableHandle;

        String schemaName = handle.schemaName();
        String tableName = handle.tableName();
        String location = handle.location();

        List<DataFileInfo> dataFileInfos = fragments.stream()
                .map(Slice::getInput)
                .map(dataFileInfoCodec::fromJson)
                .collect(toImmutableList());

        SchemaTableName schemaTableName = schemaTableName(schemaName, tableName);

        ColumnMappingMode columnMappingMode = handle.columnMappingMode();
        String schemaString = handle.schemaString();
        List<String> columnNames = handle.inputColumns().stream().map(DeltaLakeColumnHandle::baseColumnName).collect(toImmutableList());
        List<String> physicalPartitionNames = handle.inputColumns().stream()
                .filter(column -> column.columnType() == PARTITION_KEY)
                .map(DeltaLakeColumnHandle::basePhysicalColumnName)
                .collect(toImmutableList());
        long commitVersion = 0;
        Optional<Long> attemptedVersion = Optional.empty();
        try {
            TransactionLogWriter transactionLogWriter;
            if (handle.readVersion().isEmpty()) {
                // For CTAS there is no risk of multiple writers racing. Using writer without transaction isolation so we are not limiting support for CTAS to
                // filesystems for which we have proper implementations of TransactionLogSynchronizers.
                transactionLogWriter = transactionLogWriterFactory.newWriterWithoutTransactionIsolation(session, handle.location(), getTableCredentials(VendedCredentialsHandle.empty(handle.location())));
            }
            else {
                Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(VendedCredentialsHandle.empty(location));
                TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
                commitVersion = getMandatoryCurrentVersion(fileSystem, handle.location(), handle.readVersion().orElseThrow()) + 1;
                if (commitVersion != handle.readVersion().orElseThrow() + 1) {
                    throw new TransactionConflictException(format(
                            "Conflicting concurrent writes found. Expected transaction log version: %s, actual version: %s",
                            handle.readVersion().orElseThrow(),
                            commitVersion - 1));
                }
                transactionLogWriter = transactionLogWriterFactory.createFileSystemWriter(session, location, tableCredentials);
            }
            Map<String, String> configuration = configurationForNewTable(handle.checkpointInterval(), handle.changeDataFeedEnabled(), handle.deletionVectorsEnabled(), handle.objectStoreLayoutEnabled(), columnMappingMode, handle.maxColumnId());
            MetadataEntry metadataEntry = MetadataEntry.builder()
                    .setDescription(handle.comment())
                    .setSchemaString(schemaString)
                    .setPartitionColumns(handle.partitionedBy())
                    .setConfiguration(configuration)
                    .build();
            appendTableEntries(
                    commitVersion,
                    transactionLogWriter,
                    handle.replace() ? CREATE_OR_REPLACE_TABLE_AS_OPERATION : CREATE_TABLE_AS_OPERATION,
                    session,
                    handle.protocolEntry(),
                    metadataEntry);
            appendAddFileEntries(transactionLogWriter, dataFileInfos, physicalPartitionNames, getPhysicalColumnNames(handle.inputColumns()), true);
            if (handle.readVersion().isPresent()) {
                long writeTimestamp = Instant.now().toEpochMilli();
                DeltaLakeTableHandle deltaLakeTableHandle = checkValidTableHandle(getTableHandle(session, schemaTableName, Optional.empty(), Optional.empty()));
                try (Stream<AddFileEntry> activeFiles = transactionLogAccess.getActiveFiles(session, deltaLakeTableHandle, getTableCredentials(deltaLakeTableHandle.toCredentialsHandle()), getSnapshot(session, deltaLakeTableHandle))) {
                    Iterator<AddFileEntry> addFileEntryIterator = activeFiles.iterator();
                    while (addFileEntryIterator.hasNext()) {
                        AddFileEntry addFileEntry = addFileEntryIterator.next();
                        transactionLogWriter.appendRemoveFileEntry(new RemoveFileEntry(addFileEntry.getPath(), addFileEntry.getPartitionValues(), writeTimestamp, true, addFileEntry.getDeletionVector()));
                    }
                }
            }
            attemptedVersion = Optional.of(commitVersion);
            transactionLogWriter.flush();
        }
        catch (Exception e) {
            // CREATE rolls back the whole transaction log, while a replace keeps a commit that landed despite the failure
            if (handle.readVersion().isPresent()) {
                commitVersion = recoverOwnCommit(session, location, getTableCredentials(handle.toCredentialsHandle()), attemptedVersion, dataFileInfos, e);
            }
            else {
                // TODO perhaps it should happen in a background thread (https://github.com/trinodb/trino/issues/12011)
                cleanupFailedWrite(session, location, getTableCredentials(handle.toCredentialsHandle()), dataFileInfos);
                deleteTransactionLogAfterFailedCreate(session, location);
                throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", e);
            }
        }
        try {
            Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(handle.toCredentialsHandle());
            if (handle.replace() && handle.readVersion().isPresent()) {
                writeCheckpointIfNeeded(session, schemaTableName, handle.location(), tableCredentials, handle.readVersion().orElseThrow(), handle.checkpointInterval(), commitVersion, handle.existingColumns(), Optional.of(handle.inputColumns()));
            }

            if (isCollectExtendedStatisticsColumnStatisticsOnWrite(session) && !computedStatistics.isEmpty()) {
                Optional<Instant> maxFileModificationTime = dataFileInfos.stream()
                        .map(DataFileInfo::creationTime)
                        .max(Long::compare)
                        .map(Instant::ofEpochMilli);
                Map<String, String> physicalColumnMapping = DeltaLakeSchemaSupport.getColumnMetadata(schemaString, typeManager, columnMappingMode, handle.partitionedBy()).stream()
                        .map(e -> Map.entry(e.name(), e.physicalName()))
                        .collect(toImmutableMap(Entry::getKey, Entry::getValue));

                updateTableStatistics(
                        session,
                        Optional.empty(),
                        schemaTableName,
                        location,
                        tableCredentials,
                        maxFileModificationTime,
                        computedStatistics,
                        columnNames,
                        Optional.of(physicalColumnMapping),
                        true);
            }

            Table table = buildTable(session, schemaTableName, location, handle.external(), handle.comment(), commitVersion, handle.schemaString());
            PrincipalPrivileges principalPrivileges = buildInitialPrivilegeSet(table.getOwner().orElseThrow());

            // As a precaution, clear the caches
            statisticsAccess.invalidateCache(schemaTableName, Optional.of(location));
            tableStatisticsProvider.invalidateCache(schemaTableName, Optional.of(location));
            transactionLogAccess.invalidateCache(schemaTableName, Optional.of(location));
            if (handle.readVersion().isPresent()) {
                metastore.replaceTable(table, principalPrivileges);
            }
            else {
                metastore.createTable(table, principalPrivileges);
            }
        }
        catch (Exception e) {
            // Remove the transaction log entry if the table creation fails
            if (handle.readVersion().isEmpty()) {
                deleteTransactionLogAfterFailedCreate(session, location);
            }
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", e);
        }

        return Optional.empty();
    }

    private void deleteTransactionLogAfterFailedCreate(ConnectorSession session, String location)
    {
        Location transactionLogDir = Location.of(getTransactionLogDir(location));
        try {
            fileSystemFactory.create(session, location).deleteDirectory(transactionLogDir);
        }
        catch (IOException ioException) {
            // Nothing to do, the IOException is probably the same reason why the initial write failed
            LOG.error(ioException, "Transaction log cleanup failed during CREATE TABLE rollback");
        }
    }

    @Override
    public void setTableComment(ConnectorSession session, ConnectorTableHandle tableHandle, Optional<String> comment)
    {
        DeltaLakeTableHandle handle = checkValidTableHandle(tableHandle);
        checkSupportedWriterVersion(handle);
        ColumnMappingMode columnMappingMode = getColumnMappingMode(handle.getMetadataEntry(), handle.getProtocolEntry());
        if (columnMappingMode != ID && columnMappingMode != NAME && columnMappingMode != NONE) {
            throw new TrinoException(NOT_SUPPORTED, "Setting a table comment with column mapping %s is not supported".formatted(columnMappingMode));
        }
        MetadataEntry metadataEntry = handle.getMetadataEntry();
        ProtocolEntry protocolEntry = handle.getProtocolEntry();
        checkUnsupportedWriterFeatures(protocolEntry);

        try {
            long commitVersion = handle.getReadVersion() + 1;

            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, handle, getTableCredentials(handle.toCredentialsHandle()));
            appendTableEntries(
                    commitVersion,
                    transactionLogWriter,
                    SET_TBLPROPERTIES_OPERATION,
                    session,
                    protocolEntry,
                    MetadataEntry.builder(handle.getMetadataEntry())
                            .setDescription(comment)
                            .build());
            transactionLogWriter.flush();
            enqueueUpdateInfo(session, handle.getSchemaName(), handle.getTableName(), commitVersion, metadataEntry.getSchemaString(), comment);
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, format("Unable to comment on table: %s.%s", handle.getSchemaName(), handle.getTableName()), e);
        }
    }

    @Override
    public void setColumnComment(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, Optional<String> comment)
    {
        DeltaLakeTableHandle deltaLakeTableHandle = (DeltaLakeTableHandle) tableHandle;
        DeltaLakeColumnHandle deltaLakeColumnHandle = (DeltaLakeColumnHandle) column;
        verify(deltaLakeColumnHandle.isBaseColumn(), "Unexpected dereference: %s", column);
        checkSupportedWriterVersion(deltaLakeTableHandle);
        ColumnMappingMode columnMappingMode = getColumnMappingMode(deltaLakeTableHandle.getMetadataEntry(), deltaLakeTableHandle.getProtocolEntry());
        if (columnMappingMode != ID && columnMappingMode != NAME && columnMappingMode != NONE) {
            throw new TrinoException(NOT_SUPPORTED, "Setting a column comment with column mapping %s is not supported".formatted(columnMappingMode));
        }
        ProtocolEntry protocolEntry = deltaLakeTableHandle.getProtocolEntry();
        checkUnsupportedWriterFeatures(protocolEntry);

        try {
            long commitVersion = deltaLakeTableHandle.getReadVersion() + 1;

            DeltaLakeTable deltaTable = DeltaLakeTable.builder(deltaLakeTableHandle.getMetadataEntry(), deltaLakeTableHandle.getProtocolEntry())
                    .setColumnComment(deltaLakeColumnHandle.baseColumnName(), comment.orElse(null))
                    .build();
            String schemaString = serializeSchemaAsJson(deltaTable);

            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, deltaLakeTableHandle, getTableCredentials(deltaLakeTableHandle.toCredentialsHandle()));
            appendTableEntries(
                    commitVersion,
                    transactionLogWriter,
                    CHANGE_COLUMN_OPERATION,
                    session,
                    protocolEntry,
                    MetadataEntry.builder(deltaLakeTableHandle.getMetadataEntry())
                            .setSchemaString(schemaString)
                            .build());
            transactionLogWriter.flush();
            enqueueUpdateInfo(
                    session,
                    deltaLakeTableHandle.getSchemaName(),
                    deltaLakeTableHandle.getTableName(),
                    commitVersion,
                    schemaString,
                    Optional.ofNullable(deltaLakeTableHandle.getMetadataEntry().getDescription()));
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, format("Unable to add '%s' column comment for: %s.%s", deltaLakeColumnHandle.baseColumnName(), deltaLakeTableHandle.getSchemaName(), deltaLakeTableHandle.getTableName()), e);
        }
    }

    @Override
    public void setViewComment(ConnectorSession session, SchemaTableName viewName, Optional<String> comment)
    {
        trinoViewHiveMetastore.updateViewComment(session, viewName, comment);
    }

    @Override
    public void setViewColumnComment(ConnectorSession session, SchemaTableName viewName, String columnName, Optional<String> comment)
    {
        trinoViewHiveMetastore.updateViewColumnComment(session, viewName, columnName, comment);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnMetadata newColumnMetadata, ColumnPosition position)
    {
        if (position instanceof ColumnPosition.First) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding columns with FIRST clause");
        }
        if (position instanceof ColumnPosition.After) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding columns with AFTER clause");
        }
        verify(position instanceof ColumnPosition.Last, "ColumnPosition must be instance of Last");

        DeltaLakeTableHandle handle = checkValidTableHandle(tableHandle);
        ProtocolEntry protocolEntry = handle.getProtocolEntry();
        checkSupportedWriterVersion(handle);
        ColumnMappingMode columnMappingMode = getColumnMappingMode(handle.getMetadataEntry(), protocolEntry);
        Optional<Boolean> changeDataFeedEnabled = changeDataFeedEnabled(handle.getMetadataEntry(), protocolEntry);
        if (changeDataFeedEnabled.orElse(false) && CHANGE_DATA_FEED_COLUMN_NAMES.contains(newColumnMetadata.getName())) {
            throw new TrinoException(NOT_SUPPORTED, "Column name %s is forbidden when change data feed is enabled".formatted(newColumnMetadata.getName()));
        }
        boolean deletionVectorEnabled = isDeletionVectorEnabled(handle.getMetadataEntry(), protocolEntry);
        checkUnsupportedWriterFeatures(protocolEntry);

        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(handle.toCredentialsHandle());
        if (!newColumnMetadata.isNullable()) {
            boolean tableHasDataFiles;
            try (Stream<AddFileEntry> addFileEntries = transactionLogAccess.getActiveFiles(
                    session,
                    handle,
                    tableCredentials,
                    getSnapshot(session, handle),
                    TupleDomain.all(),
                    alwaysFalse())) {
                tableHasDataFiles = addFileEntries.findAny().isPresent();
            }
            if (tableHasDataFiles) {
                throw new TrinoException(DELTA_LAKE_BAD_WRITE, format("Unable to add NOT NULL column '%s' for non-empty table: %s.%s", newColumnMetadata.getName(), handle.getSchemaName(), handle.getTableName()));
            }
        }

        AtomicInteger maxColumnId = switch (columnMappingMode) {
            case NONE -> new AtomicInteger();
            case ID, NAME -> new AtomicInteger(getMaxColumnId(handle.getMetadataEntry()));
            default -> throw new IllegalArgumentException("Unexpected column mapping mode: " + columnMappingMode);
        };
        Object columnType = serializeColumnType(columnMappingMode, maxColumnId, newColumnMetadata.getType());

        try {
            long commitVersion = handle.getReadVersion() + 1;

            DeltaLakeTable deltaTable = DeltaLakeTable.builder(handle.getMetadataEntry(), handle.getProtocolEntry())
                    .addColumn(
                            newColumnMetadata.getName(),
                            columnType,
                            newColumnMetadata.isNullable(),
                            newColumnMetadata.getComment(),
                            generateColumnMetadata(columnMappingMode, maxColumnId))
                    .build();
            String schemaString = serializeSchemaAsJson(deltaTable);
            Map<String, String> configuration = new HashMap<>(handle.getMetadataEntry().getConfiguration());
            if (columnMappingMode == ID || columnMappingMode == NAME) {
                checkArgument(maxColumnId.get() > 0, "maxColumnId must be larger than 0: %s", maxColumnId);
                configuration.put(MAX_COLUMN_ID_CONFIGURATION_KEY, String.valueOf(maxColumnId.get()));
            }

            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, handle, tableCredentials);
            appendTableEntries(
                    commitVersion,
                    transactionLogWriter,
                    ADD_COLUMN_OPERATION,
                    session,
                    protocolEntry(
                            ProtocolEntry.builder(protocolEntry),
                            ImmutableList.of(newColumnMetadata.getType()),
                            changeDataFeedEnabled,
                            columnMappingMode,
                            deletionVectorEnabled),
                    MetadataEntry.builder(handle.getMetadataEntry())
                            .setSchemaString(schemaString)
                            .setConfiguration(configuration)
                            .build());
            transactionLogWriter.flush();
            enqueueUpdateInfo(
                    session,
                    handle.getSchemaName(),
                    handle.getTableName(),
                    commitVersion,
                    schemaString,
                    Optional.ofNullable(handle.getMetadataEntry().getDescription()));
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, format("Unable to add '%s' column for: %s.%s %s", newColumnMetadata.getName(), handle.getSchemaName(), handle.getTableName(), requireNonNullElse(e.getMessage(), e)), e);
        }
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) tableHandle;
        DeltaLakeColumnHandle deltaLakeColumn = (DeltaLakeColumnHandle) columnHandle;
        verify(deltaLakeColumn.isBaseColumn(), "Unexpected dereference: %s", deltaLakeColumn);
        String dropColumnName = deltaLakeColumn.baseColumnName();
        MetadataEntry metadataEntry = table.getMetadataEntry();
        ProtocolEntry protocolEntry = table.getProtocolEntry();
        checkUnsupportedWriterFeatures(protocolEntry);

        checkSupportedWriterVersion(table);
        if (!getGeneratedColumnExpressions(metadataEntry).isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot drop column from table with generated columns");
        }
        checkColumnNotReferencedByCheckConstraints(metadataEntry, protocolEntry, dropColumnName, "drop");
        ColumnMappingMode columnMappingMode = getColumnMappingMode(metadataEntry, protocolEntry);
        if (columnMappingMode != ColumnMappingMode.NAME && columnMappingMode != ColumnMappingMode.ID) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot drop column from table using column mapping mode " + columnMappingMode);
        }

        long commitVersion = table.getReadVersion() + 1;
        List<String> partitionColumns = metadataEntry.getOriginalPartitionColumns();
        if (partitionColumns.contains(dropColumnName)) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot drop partition column: " + dropColumnName);
        }

        // Use equalsIgnoreCase because the remote column name can contain uppercase characters
        // Creating a table with ambiguous names (e.g. "a" and "A") is disallowed, so this should be safe
        List<DeltaLakeColumnMetadata> columns = extractSchema(metadataEntry, protocolEntry, typeManager);
        List<String> columnNames = getExactColumnNames(metadataEntry).stream()
                .filter(name -> !name.equalsIgnoreCase(dropColumnName))
                .collect(toImmutableList());
        if (columns.size() == columnNames.size()) {
            throw new ColumnNotFoundException(table.schemaTableName(), dropColumnName);
        }
        if (columnNames.size() == partitionColumns.size()) {
            throw new TrinoException(NOT_SUPPORTED, "Dropping the last non-partition column is unsupported");
        }
        Map<String, String> lowerCaseToExactColumnNames = getExactColumnNames(metadataEntry).stream()
                .collect(toImmutableMap(name -> name.toLowerCase(ENGLISH), identity()));
        Map<String, String> physicalColumnNameMapping = columns.stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::name, DeltaLakeColumnMetadata::physicalName));

        DeltaLakeTable deltaTable = DeltaLakeTable.builder(metadataEntry, protocolEntry)
                .removeColumn(dropColumnName)
                .build();
        if (deltaTable.columns().size() == partitionColumns.size()) {
            throw new TrinoException(NOT_SUPPORTED, "Dropping the last non-partition column is unsupported");
        }

        String schemaString = serializeSchemaAsJson(deltaTable);
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(table.toCredentialsHandle());
        try {
            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, table, tableCredentials);
            appendTableEntries(
                    commitVersion,
                    transactionLogWriter,
                    DROP_COLUMN_OPERATION,
                    session,
                    protocolEntry,
                    MetadataEntry.builder(metadataEntry)
                            .setSchemaString(schemaString)
                            .build());
            transactionLogWriter.flush();
            enqueueUpdateInfo(session, table.getSchemaName(), table.getTableName(), commitVersion, schemaString, Optional.ofNullable(metadataEntry.getDescription()));
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, format("Unable to drop '%s' column from: %s.%s", dropColumnName, table.getSchemaName(), table.getTableName()), e);
        }

        try {
            statisticsAccess.readExtendedStatistics(session, table.getSchemaTableName(), table.getLocation(), tableCredentials).ifPresent(existingStatistics -> {
                ExtendedStatistics statistics = new ExtendedStatistics(
                        existingStatistics.getAlreadyAnalyzedModifiedTimeMax(),
                        existingStatistics.getColumnStatistics().entrySet().stream()
                                .filter(stats -> !stats.getKey().equalsIgnoreCase(toPhysicalColumnName(dropColumnName, lowerCaseToExactColumnNames, Optional.of(physicalColumnNameMapping))))
                                .collect(toImmutableMap(Entry::getKey, Entry::getValue)),
                        existingStatistics.getAnalyzedColumns()
                                .map(analyzedColumns -> analyzedColumns.stream().filter(column -> !column.equalsIgnoreCase(dropColumnName)).collect(toImmutableSet())));
                statisticsAccess.updateExtendedStatistics(session, table.getSchemaTableName(), table.getLocation(), tableCredentials, statistics);
            });
        }
        catch (Exception e) {
            LOG.warn(e, "Failed to update extended statistics when dropping %s column from %s table", dropColumnName, table.schemaTableName());
        }
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle, String newColumnName)
    {
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) tableHandle;
        DeltaLakeColumnHandle deltaLakeColumn = (DeltaLakeColumnHandle) columnHandle;
        verify(deltaLakeColumn.isBaseColumn(), "Unexpected dereference: %s", deltaLakeColumn);
        String sourceColumnName = deltaLakeColumn.baseColumnName();
        ProtocolEntry protocolEntry = table.getProtocolEntry();
        checkUnsupportedWriterFeatures(protocolEntry);

        checkSupportedWriterVersion(table);
        if (changeDataFeedEnabled(table.getMetadataEntry(), protocolEntry).orElse(false)) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot rename column when change data feed is enabled");
        }
        if (!getGeneratedColumnExpressions(table.getMetadataEntry()).isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot rename column in table with generated columns");
        }
        checkColumnNotReferencedByCheckConstraints(table.getMetadataEntry(), protocolEntry, sourceColumnName, "rename");

        MetadataEntry metadataEntry = table.getMetadataEntry();
        ColumnMappingMode columnMappingMode = getColumnMappingMode(metadataEntry, protocolEntry);
        if (columnMappingMode != ColumnMappingMode.NAME && columnMappingMode != ColumnMappingMode.ID) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot rename column in table using column mapping mode " + columnMappingMode);
        }

        long commitVersion = table.getReadVersion() + 1;

        // Use equalsIgnoreCase because the remote column name can contain uppercase characters
        // Creating a table with ambiguous names (e.g. "a" and "A") is disallowed, so this should be safe
        List<String> partitionColumns = metadataEntry.getOriginalPartitionColumns().stream()
                .map(columnName -> columnName.equalsIgnoreCase(sourceColumnName) ? newColumnName : columnName)
                .collect(toImmutableList());

        DeltaLakeTable deltaTable = DeltaLakeTable.builder(metadataEntry, protocolEntry)
                .renameColumn(sourceColumnName, newColumnName)
                .build();
        String schemaString = serializeSchemaAsJson(deltaTable);
        try {
            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, table, getTableCredentials(table.toCredentialsHandle()));
            appendTableEntries(
                    commitVersion,
                    transactionLogWriter,
                    RENAME_COLUMN_OPERATION,
                    session,
                    protocolEntry,
                    MetadataEntry.builder(metadataEntry)
                            .setSchemaString(schemaString)
                            .setPartitionColumns(partitionColumns)
                            .build());
            transactionLogWriter.flush();
            enqueueUpdateInfo(session, table.getSchemaName(), table.getTableName(), commitVersion, schemaString, Optional.ofNullable(metadataEntry.getDescription()));
            // Don't update extended statistics because it uses physical column names internally
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, format("Unable to rename '%s' column for: %s.%s", sourceColumnName, table.getSchemaName(), table.getTableName()), e);
        }
    }

    @Override
    public void dropNotNullConstraint(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) tableHandle;
        DeltaLakeColumnHandle column = (DeltaLakeColumnHandle) columnHandle;
        verify(column.isBaseColumn(), "Unexpected dereference: %s", column);
        String columnName = column.baseColumnName();
        MetadataEntry metadataEntry = table.getMetadataEntry();
        ProtocolEntry protocolEntry = table.getProtocolEntry();

        checkUnsupportedWriterFeatures(protocolEntry);
        checkSupportedWriterVersion(table);

        DeltaLakeTable deltaTable = DeltaLakeTable.builder(metadataEntry, protocolEntry)
                .dropNotNullConstraint(columnName)
                .build();
        long commitVersion = table.getReadVersion() + 1;
        String schemaString = serializeSchemaAsJson(deltaTable);
        try {
            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, table, getTableCredentials(table.toCredentialsHandle()));
            appendTableEntries(
                    commitVersion,
                    transactionLogWriter,
                    CHANGE_COLUMN_OPERATION,
                    session,
                    protocolEntry,
                    MetadataEntry.builder(metadataEntry)
                            .setSchemaString(schemaString)
                            .build());
            transactionLogWriter.flush();
            enqueueUpdateInfo(session, table.getSchemaName(), table.getTableName(), commitVersion, schemaString, Optional.ofNullable(metadataEntry.getDescription()));
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, format("Unable to drop not null constraint from '%s' column in: %s", columnName, table.getSchemaTableName()), e);
        }
    }

    private void appendTableEntries(
            long commitVersion,
            TransactionLogWriter transactionLogWriter,
            String operation,
            ConnectorSession session,
            ProtocolEntry protocolEntry,
            MetadataEntry metadataEntry)
    {
        transactionLogWriter.appendCommitInfoEntry(getCommitInfoEntry(session, IsolationLevel.WRITESERIALIZABLE, commitVersion, metadataEntry.getCreatedTime(), operation, 0, true));

        transactionLogWriter.appendProtocolEntry(protocolEntry);
        transactionLogWriter.appendMetadataEntry(metadataEntry);
    }

    private static void appendAddFileEntries(TransactionLogWriter transactionLogWriter, List<DataFileInfo> dataFileInfos, List<String> partitionColumnNames, List<String> physicalColumnNames, boolean dataChange)
    {
        appendAddFileEntries(transactionLogWriter, dataFileInfos, partitionColumnNames, physicalColumnNames, dataChange, Optional.empty());
    }

    private static void appendAddFileEntries(
            TransactionLogWriter transactionLogWriter,
            List<DataFileInfo> dataFileInfos,
            List<String> partitionColumnNames,
            List<String> physicalColumnNames,
            boolean dataChange,
            Optional<String> cloneSourceLocation)
    {
        Map<String, String> toPhysicalColumnNames = physicalColumnNames.stream()
                .collect(toImmutableMap(name -> name.toLowerCase(ENGLISH), identity()));
        for (DataFileInfo info : dataFileInfos) {
            Map<String, String> partitionValues = createPartitionValuesMap(partitionColumnNames, info.partitionValues());

            Optional<Map<String, Object>> minStats = toPhysicalColumnNames(info.statistics().getMinValues(), toPhysicalColumnNames);
            Optional<Map<String, Object>> maxStats = toPhysicalColumnNames(info.statistics().getMaxValues(), toPhysicalColumnNames);
            Optional<Map<String, Object>> nullStats = toPhysicalColumnNames(info.statistics().getNullCount(), toPhysicalColumnNames);
            DeltaLakeJsonFileStatistics statisticsWithExactNames = new DeltaLakeJsonFileStatistics(info.statistics().getNumRecords(), minStats, maxStats, nullStats, info.statistics().getTightBounds());

            String path = cloneSourceLocation.isPresent() && info.path().startsWith(cloneSourceLocation.get())
                    ? info.path()
                    : toUriFormat(info.path()); // Paths are RFC 2396 URI encoded https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-file-and-remove-file

            transactionLogWriter.appendAddFileEntry(
                    new AddFileEntry(
                            path,
                            partitionValues,
                            info.size(),
                            info.creationTime(),
                            dataChange,
                            Optional.of(serializeStatsAsJson(statisticsWithExactNames)),
                            Optional.empty(),
                            ImmutableMap.of(),
                            info.deletionVector()));
        }
    }

    private static Optional<Map<String, Object>> toPhysicalColumnNames(Optional<Map<String, Object>> statistics, Map</* lowercase*/ String, String> lowerCaseToExactColumnNames)
    {
        return statistics.map(statsMap -> statsMap.entrySet().stream()
                .collect(toImmutableMap(
                        // Lowercase column names because io.trino.parquet.reader.MetadataReader lowercase the path
                        stats -> lowerCaseToExactColumnNames.getOrDefault(stats.getKey().toLowerCase(ENGLISH), stats.getKey()),
                        Entry::getValue)));
    }

    @Override
    public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> columns, RetryMode retryMode)
    {
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) tableHandle;
        checkWriteAllowed(session, table);
        checkWriteSupported(table);

        List<DeltaLakeColumnHandle> inputColumns = columns.stream()
                .map(handle -> (DeltaLakeColumnHandle) handle)
                .collect(toImmutableList());

        ConnectorTableMetadata tableMetadata = getTableMetadata(session, table);

        // This check acts as a safeguard in cases where the input columns may differ from the table metadata case-sensitively
        checkAllColumnsPassedOnInsert(tableMetadata, inputColumns);

        return createInsertHandle(table, inputColumns);
    }

    private DeltaLakeInsertTableHandle createInsertHandle(DeltaLakeTableHandle table, List<DeltaLakeColumnHandle> inputColumns)
    {
        String tableLocation = table.getLocation();
        return new DeltaLakeInsertTableHandle(
                table.getSchemaTableName(),
                tableLocation,
                table.getMetadataEntry(),
                table.getProtocolEntry(),
                inputColumns,
                table.getReadVersion(),
                table.toCredentialsHandle());
    }

    private void checkAllColumnsPassedOnInsert(ConnectorTableMetadata tableMetadata, List<DeltaLakeColumnHandle> insertColumns)
    {
        List<String> allColumnNames = tableMetadata.getColumns().stream()
                .filter(not(ColumnMetadata::isHidden))
                .map(ColumnMetadata::getName)
                .collect(toImmutableList());

        List<String> insertColumnNames = insertColumns.stream()
                // Lowercase because the above allColumnNames uses lowercase
                .map(column -> column.baseColumnName().toLowerCase(ENGLISH))
                .collect(toImmutableList());

        checkArgument(allColumnNames.equals(insertColumnNames), "Not all table columns passed on INSERT; table columns=%s; insert columns=%s", allColumnNames, insertColumnNames);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(
            ConnectorSession session,
            ConnectorInsertTableHandle insertHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        DeltaLakeInsertTableHandle handle = (DeltaLakeInsertTableHandle) insertHandle;
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(handle.credentialsHandle());

        List<DataFileInfo> dataFileInfos = fragments.stream()
                .map(Slice::getInput)
                .map(dataFileInfoCodec::fromJson)
                .collect(toImmutableList());

        AtomicReference<Long> attemptedVersion = new AtomicReference<>();
        long commitVersion;
        try {
            IsolationLevel isolationLevel = getIsolationLevel(handle.metadataEntry());
            AtomicReference<Long> readVersion = new AtomicReference<>(handle.readVersion());
            commitVersion = Failsafe.with(TRANSACTION_CONFLICT_RETRY_POLICY)
                    .get(context -> commitInsertOperation(session, handle, sourceTableHandles, isolationLevel, dataFileInfos, readVersion, attemptedVersion, context.getAttemptCount()));
        }
        catch (Exception e) {
            commitVersion = recoverOwnCommit(session, handle.location(), tableCredentials, Optional.ofNullable(attemptedVersion.get()), dataFileInfos, e);
        }
        try {
            writeCheckpointIfNeeded(session, handle.tableName(), handle.location(), tableCredentials, handle.readVersion(), handle.metadataEntry().getCheckpointInterval(), commitVersion, Optional.empty(), Optional.empty());
            enqueueUpdateInfo(session, handle.tableName().getSchemaName(), handle.tableName().getTableName(), commitVersion, handle.metadataEntry().getSchemaString(), Optional.ofNullable(handle.metadataEntry().getDescription()));

            if (isCollectExtendedStatisticsColumnStatisticsOnWrite(session) && !computedStatistics.isEmpty() && !dataFileInfos.isEmpty()) {
                // TODO (https://github.com/trinodb/trino/issues/16088) Add synchronization when version conflict for INSERT is resolved.
                Optional<Instant> maxFileModificationTime = dataFileInfos.stream()
                        .map(DataFileInfo::creationTime)
                        .max(Long::compare)
                        .map(Instant::ofEpochMilli);
                updateTableStatistics(
                        session,
                        Optional.empty(),
                        handle.tableName(),
                        handle.location(),
                        tableCredentials,
                        maxFileModificationTime,
                        computedStatistics,
                        getExactColumnNames(handle.metadataEntry()),
                        Optional.of(extractSchema(handle.metadataEntry(), handle.protocolEntry(), typeManager).stream()
                                .collect(toImmutableMap(DeltaLakeColumnMetadata::name, DeltaLakeColumnMetadata::physicalName))),
                        true);
            }
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", e);
        }

        return Optional.empty();
    }

    private long commitInsertOperation(
            ConnectorSession session,
            DeltaLakeInsertTableHandle handle,
            List<ConnectorTableHandle> sourceTableHandles,
            IsolationLevel isolationLevel,
            List<DataFileInfo> dataFileInfos,
            AtomicReference<Long> readVersion,
            AtomicReference<Long> attemptedVersion,
            int attemptCount)
            throws IOException
    {
        TrinoFileSystem fileSystem = fileSystemFactory.create(session, getTableCredentials(handle.credentialsHandle()));
        long currentVersion = getMandatoryCurrentVersion(fileSystem, handle.location(), readVersion.get());

        List<DeltaLakeTableHandle> sameAsTargetSourceTableHandles = getSameAsTargetSourceTableHandles(sourceTableHandles, handle.tableName());
        List<TupleDomain<DeltaLakeColumnHandle>> enforcedSourcePartitionConstraints = sameAsTargetSourceTableHandles.stream()
                .map(DeltaLakeTableHandle::getEnforcedPartitionConstraint)
                .collect(toImmutableList());
        if (checkForConcurrentTransactionConflicts(session, fileSystem, enforcedSourcePartitionConstraints, isolationLevel, currentVersion, readVersion, Optional.ofNullable(attemptedVersion.get()), handle.location(), attemptCount)) {
            return attemptedVersion.get();
        }
        long commitVersion = currentVersion + 1;
        writeTransactionLogForInsertOperation(session, handle, sameAsTargetSourceTableHandles.isEmpty(), isolationLevel, dataFileInfos, commitVersion, currentVersion, attemptedVersion);
        return commitVersion;
    }

    private List<DeltaLakeTableHandle> getSameAsTargetSourceTableHandles(
            List<ConnectorTableHandle> sourceTableHandles,
            SchemaTableName schemaTableName)
    {
        return sourceTableHandles.stream()
                .filter(sourceTableHandle -> sourceTableHandle instanceof DeltaLakeTableHandle)
                .map(DeltaLakeTableHandle.class::cast)
                .filter(tableHandle -> schemaTableName.equals(tableHandle.getSchemaTableName())
                        // disregard time travel table handles
                        && !tableHandle.isTimeTravel())
                .collect(toImmutableList());
    }

    /**
     * Fails when a concurrent commit changes the metadata or protocol, adds or removes files in the partitions this operation read,
     * or, on the serializable isolation level, exists at all. Returns true when the version the last attempt targeted is this query's commit.
     */
    private boolean checkForConcurrentTransactionConflicts(
            ConnectorSession session,
            TrinoFileSystem fileSystem,
            List<TupleDomain<DeltaLakeColumnHandle>> enforcedSourcePartitionConstraints,
            IsolationLevel isolationLevel,
            long currentVersion,
            AtomicReference<Long> readVersion,
            Optional<Long> attemptedVersion,
            String tableLocation,
            int attemptCount)
    {
        long readVersionValue = readVersion.get();
        if (currentVersion > readVersionValue) {
            for (long version = readVersionValue + 1; version <= currentVersion; version++) {
                DeltaLakeCommitSummary commitSummary = readCommitSummary(fileSystem, tableLocation, version);
                if (isOwnCommit(session, commitSummary, attemptedVersion)) {
                    return true;
                }
                checkNoMetadataUpdates(commitSummary);
                checkNoProtocolUpdates(commitSummary);

                switch (isolationLevel) {
                    case WRITESERIALIZABLE -> {
                        if (!enforcedSourcePartitionConstraints.isEmpty()) {
                            TupleDomain<DeltaLakeColumnHandle> enforcedSourcePartitionConstraintsUnion = TupleDomain.columnWiseUnion(enforcedSourcePartitionConstraints);

                            checkIfCommittedAddedFilesConflictWithCurrentOperation(enforcedSourcePartitionConstraintsUnion, commitSummary);
                            checkIfCommittedRemovedFilesConflictWithCurrentOperation(enforcedSourcePartitionConstraintsUnion, commitSummary);
                        }
                    }
                    case SERIALIZABLE -> throw new TransactionFailedException("Conflicting concurrent writes with the current operation on Serializable isolation level");
                }

                LOG.debug("Completed checking for conflicts in the query %s for target table version: %s Attempt: %s ", session.getQueryId(), commitSummary.getVersion(), attemptCount);
            }

            // Avoid re-reading already processed transaction log entries in case of retries
            readVersion.set(currentVersion);
        }
        return false;
    }

    /**
     * Fails when a concurrent commit changes the metadata or protocol, or removes a file this OPTIMIZE rewrote.
     * Returns true when the version the last attempt targeted is this query's commit.
     */
    private boolean checkForConcurrentOptimizeConflicts(
            ConnectorSession session,
            TrinoFileSystem fileSystem,
            Set<DeltaLakeScannedDataFile> scannedDataFiles,
            long currentVersion,
            AtomicReference<Long> readVersion,
            Optional<Long> attemptedVersion,
            String tableLocation,
            int attemptCount)
    {
        long readVersionValue = readVersion.get();
        if (currentVersion <= readVersionValue) {
            return false;
        }
        if (checkForConcurrentOptimizeConflicts(fileSystem, tableLocation, scannedDataFiles, readVersionValue, currentVersion, commitSummary -> isOwnCommit(session, commitSummary, attemptedVersion))) {
            return true;
        }
        LOG.debug("Completed checking for OPTIMIZE conflicts in the query %s for table versions %s to %s. Attempt: %s", session.getQueryId(), readVersionValue + 1, currentVersion, attemptCount);
        // Avoid re-reading already processed transaction log entries in case of retries
        readVersion.set(currentVersion);
        return false;
    }

    /**
     * Returns true when the version the last attempt targeted is this query's commit.
     */
    @VisibleForTesting
    static boolean checkForConcurrentOptimizeConflicts(
            TrinoFileSystem fileSystem,
            String tableLocation,
            Set<DeltaLakeScannedDataFile> scannedDataFiles,
            long readVersion,
            long currentVersion,
            Predicate<DeltaLakeCommitSummary> ownCommit)
    {
        Location tableLocationPath = Location.of(tableLocation);
        Set<String> scannedFilePaths = scannedDataFiles.stream()
                .map(DeltaLakeScannedDataFile::path)
                .collect(toImmutableSet());
        for (long version = readVersion + 1; version <= currentVersion; version++) {
            DeltaLakeCommitSummary commitSummary = readCommitSummary(fileSystem, tableLocation, version);
            if (ownCommit.test(commitSummary)) {
                return true;
            }
            checkNoMetadataUpdates(commitSummary);
            checkNoProtocolUpdates(commitSummary);

            for (String removedFilePath : commitSummary.getRemovedFilesPaths()) {
                if (scannedFilePaths.contains(buildSplitPath(tableLocationPath, removedFilePath).toString())) {
                    throw new TransactionFailedException("Conflicting concurrent writes found. Data files rewritten by OPTIMIZE were removed by another concurrent write operation.");
                }
            }
        }
        return false;
    }

    private static DeltaLakeCommitSummary readCommitSummary(TrinoFileSystem fileSystem, String tableLocation, long version)
    {
        TransactionLogEntries transactionLogEntries;
        try {
            transactionLogEntries = getEntriesFromJson(version, fileSystem.newInputFile(getTransactionLogJsonEntryPath(getTransactionLogDir(tableLocation), version)), DataSize.of(0, BYTE))
                    .orElseThrow(() -> new TrinoException(DELTA_LAKE_BAD_DATA, "Delta Lake log entries are missing for version " + version));
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_FILESYSTEM_ERROR, "Failed to access table metadata", e);
        }
        return new DeltaLakeCommitSummary(version, transactionLogEntries, fileSystem);
    }

    /**
     * A commit is this operation's own only if it is at the version the latest write attempt targeted, and this query wrote it.
     */
    private static boolean isOwnCommit(ConnectorSession session, DeltaLakeCommitSummary commitSummary, Optional<Long> attemptedVersion)
    {
        return attemptedVersion.isPresent()
                && attemptedVersion.get() == commitSummary.getVersion()
                && commitSummary.getQueryId().filter(session.getQueryId()::equals).isPresent();
    }

    /**
     * Returns the version of this operation's own commit, when the failed write landed anyway.
     * When no write was attempted, another writer's entry holds the attempted version, or the entry is absent after
     * the log synchronizer reported a conflict, removes the data files the operation wrote and fails. Otherwise, when
     * the attempted entry is absent or cannot be read, the outcome is unknown, so it fails without removing them,
     * as a write still in flight may land and reference them.
     */
    private long recoverOwnCommit(
            ConnectorSession session,
            String tableLocation,
            Optional<DeltaLakeTableCredentials> tableCredentials,
            Optional<Long> attemptedVersion,
            List<DataFileInfo> dataFiles,
            Exception failure)
    {
        if (attemptedVersion.isPresent()) {
            long version = attemptedVersion.get();
            Optional<DeltaLakeCommitSummary> commitSummary;
            boolean outcomeUnknown;
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
                Location logEntry = getTransactionLogJsonEntryPath(getTransactionLogDir(tableLocation), version);
                commitSummary = getEntriesFromJson(version, fileSystem.newInputFile(logEntry), DataSize.of(0, BYTE))
                        .map(transactionLogEntries -> new DeltaLakeCommitSummary(version, transactionLogEntries, fileSystem));
                // A log synchronizer reports a conflict only when it did not write the entry, or found it already written.
                // Azure is the exception: it reports any failed rename as a conflict, including a timeout, and when deleting
                // the temporary file fails too, the rename can still land after this read
                outcomeUnknown = commitSummary.isEmpty() && Throwables.getCausalChain(failure).stream().noneMatch(TransactionConflictException.class::isInstance);
            }
            catch (IOException | RuntimeException e) {
                failure.addSuppressed(e);
                commitSummary = Optional.empty();
                outcomeUnknown = true;
            }
            if (outcomeUnknown) {
                // The commit may still land, so the files stay
                throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", failure);
            }
            if (commitSummary.isPresent() && isOwnCommit(session, commitSummary.get(), attemptedVersion)) {
                LOG.warn(failure, "Transaction log entry for version %s of table %s was written despite the failure, treating it as committed", version, tableLocation);
                return version;
            }
        }
        // TODO perhaps it should happen in a background thread (https://github.com/trinodb/trino/issues/12011)
        cleanupFailedWrite(session, tableLocation, tableCredentials, dataFiles);
        throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", failure);
    }

    private static void checkNoProtocolUpdates(DeltaLakeCommitSummary commitSummary)
    {
        if (commitSummary.getProtocol().isPresent()) {
            throw new TransactionFailedException("Conflicting concurrent writes found. Protocol changed by concurrent write operation");
        }
    }

    private static void checkNoMetadataUpdates(DeltaLakeCommitSummary commitSummary)
    {
        if (!commitSummary.getMetadataUpdates().isEmpty()) {
            throw new TransactionFailedException("Conflicting concurrent writes found. Metadata changed by concurrent write operation");
        }
    }

    private static void checkIfCommittedAddedFilesConflictWithCurrentOperation(TupleDomain<DeltaLakeColumnHandle> enforcedSourcePartitionConstraints, DeltaLakeCommitSummary commitSummary)
    {
        Set<Map<String, Optional<String>>> addedFilesCanonicalPartitionValues = commitSummary.getIsBlindAppend().orElse(false)
                // Do not conflict with blind appends. Blind appends can be placed before or after the current operation
                // when backtracking which serializable sequence of operations led to the current state of the table.
                ? Set.of()
                : commitSummary.getAddedFilesCanonicalPartitionValues();

        if (addedFilesCanonicalPartitionValues.isEmpty()) {
            return;
        }

        boolean readWholeTable = enforcedSourcePartitionConstraints.isAll();
        if (readWholeTable) {
            throw new TransactionFailedException("Conflicting concurrent writes found. Data files added in the modified table by concurrent write operation.");
        }

        Map<DeltaLakeColumnHandle, Domain> enforcedDomains = enforcedSourcePartitionConstraints.getDomains().orElseThrow();
        boolean conflictingAddFilesFound = addedFilesCanonicalPartitionValues.stream()
                .anyMatch(canonicalPartitionValues -> partitionMatchesPredicate(canonicalPartitionValues, enforcedDomains));
        if (conflictingAddFilesFound) {
            throw new TransactionFailedException("Conflicting concurrent writes found. Data files were added in the modified table by another concurrent write operation.");
        }
    }

    private static void checkIfCommittedRemovedFilesConflictWithCurrentOperation(TupleDomain<DeltaLakeColumnHandle> enforcedSourcePartitionConstraints, DeltaLakeCommitSummary commitSummary)
    {
        if (commitSummary.getIsBlindAppend().orElse(false)) {
            // Do not conflict with blind appends. Blind appends can be placed before or after the current operation
            // when backtracking which serializable sequence of operations led to the current state of the table.
            checkState(commitSummary.getRemovedFilesCanonicalPartitionValues().isEmpty(), "Blind append transaction %s cannot contain removed files", commitSummary.getVersion());
            checkState(!commitSummary.isContainsRemoveFileWithoutPartitionValues(), "Blind append transaction %s cannot contain removed files", commitSummary.getVersion());
            return;
        }
        if (commitSummary.isContainsRemoveFileWithoutPartitionValues()) {
            // Can't perform reconciliation between disjoint partitions when it is not clear which partitions are affected by the winning commit.
            throw new TransactionFailedException("Conflicting concurrent writes found. Data files removed in the modified table by another concurrent write operation.");
        }

        if (commitSummary.getRemovedFilesCanonicalPartitionValues().isEmpty()) {
            return;
        }

        boolean readWholeTable = enforcedSourcePartitionConstraints.isAll();
        if (readWholeTable) {
            throw new TransactionFailedException("Conflicting concurrent writes found. Data files removed in the modified table by another concurrent write operation.");
        }

        Map<DeltaLakeColumnHandle, Domain> enforcedDomains = enforcedSourcePartitionConstraints.getDomains().orElseThrow();
        boolean conflictingRemoveFilesFound = commitSummary.getRemovedFilesCanonicalPartitionValues().stream()
                .anyMatch(canonicalPartitionValues -> partitionMatchesPredicate(canonicalPartitionValues, enforcedDomains));
        if (conflictingRemoveFilesFound) {
            throw new TransactionFailedException("Conflicting concurrent writes found. Data files were removed from the modified table by another concurrent write operation.");
        }
    }

    private void writeTransactionLogForInsertOperation(
            ConnectorSession session,
            DeltaLakeInsertTableHandle insertTableHandle,
            boolean isBlindAppend,
            IsolationLevel isolationLevel,
            List<DataFileInfo> dataFileInfos,
            long commitVersion,
            long currentVersion,
            AtomicReference<Long> attemptedVersion)
            throws IOException
    {
        // it is not obvious why we need to persist this readVersion
        TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, insertTableHandle.location(), insertTableHandle.metadataEntry(), insertTableHandle.protocolEntry(), getTableCredentials(insertTableHandle.credentialsHandle()));
        transactionLogWriter.appendCommitInfoEntry(getCommitInfoEntry(session, isolationLevel, commitVersion, Instant.now().toEpochMilli(), INSERT_OPERATION, currentVersion, isBlindAppend));

        ColumnMappingMode columnMappingMode = getColumnMappingMode(insertTableHandle.metadataEntry(), insertTableHandle.protocolEntry());
        List<String> partitionColumns = getPartitionColumns(
                insertTableHandle.metadataEntry().getOriginalPartitionColumns(),
                insertTableHandle.inputColumns(),
                columnMappingMode);
        appendAddFileEntries(transactionLogWriter, dataFileInfos, partitionColumns, getPhysicalColumnNames(insertTableHandle.inputColumns()), true);

        attemptedVersion.set(commitVersion);
        transactionLogWriter.flush();
    }

    private static List<String> getPhysicalColumnNames(List<DeltaLakeColumnHandle> columns)
    {
        return columns.stream()
                .map(DeltaLakeColumnHandle::basePhysicalColumnName)
                .collect(toImmutableList());
    }

    private static List<String> getPartitionColumns(List<String> originalPartitionColumns, List<DeltaLakeColumnHandle> dataColumns, ColumnMappingMode columnMappingMode)
    {
        return switch (columnMappingMode) {
            case NAME, ID -> getPartitionColumnsForNameOrIdMapping(originalPartitionColumns, dataColumns);
            case NONE -> originalPartitionColumns;
            case UNKNOWN -> throw new TrinoException(NOT_SUPPORTED, "Unsupported column mapping mode");
        };
    }

    private static List<String> getPartitionColumnsForNameOrIdMapping(List<String> originalPartitionColumns, List<DeltaLakeColumnHandle> dataColumns)
    {
        Map<String, DeltaLakeColumnHandle> nameToDataColumns = dataColumns.stream()
                .collect(toImmutableMap(DeltaLakeColumnHandle::columnName, Function.identity()));
        // Partition values are keyed by physical name, which keeps its original case
        return originalPartitionColumns.stream()
                .map(columnName -> nameToDataColumns.get(columnName).basePhysicalColumnName())
                .collect(toImmutableList());
    }

    @Override
    public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return DELETE_ROW_AND_INSERT_ROW;
    }

    @Override
    public ColumnHandle getMergeRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return mergeRowIdColumnHandle();
    }

    @Override
    public Optional<ConnectorPartitioningHandle> getUpdateLayout(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return Optional.of(DeltaLakeUpdateHandle.INSTANCE);
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle tableHandle, Map<Integer, Collection<ColumnHandle>> updateCaseColumns, RetryMode retryMode)
    {
        DeltaLakeTableHandle handle = (DeltaLakeTableHandle) tableHandle;
        if (isAppendOnly(handle.getMetadataEntry(), handle.getProtocolEntry())) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot modify rows from a table with '" + APPEND_ONLY_CONFIGURATION_KEY + "' set to true");
        }
        checkWriteAllowed(session, handle);
        checkWriteSupported(handle);

        List<DeltaLakeColumnHandle> inputColumns = getColumns(handle.getMetadataEntry(), handle.getProtocolEntry()).stream()
                .filter(column -> column.columnType() != SYNTHESIZED)
                .collect(toImmutableList());

        DeltaLakeInsertTableHandle insertHandle = createInsertHandle(handle, inputColumns);

        Map<String, DeletionVectorEntry> deletionVectors = loadDeletionVectors(session, handle);
        return new DeltaLakeMergeTableHandle(handle.forMerge(), insertHandle, deletionVectors, findShallowCloneSourceTableLocation(session, handle));
    }

    private Optional<String> findShallowCloneSourceTableLocation(ConnectorSession session, DeltaLakeTableHandle handle)
    {
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(handle.toCredentialsHandle());
        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
        String sourceTableName;
        try {
            // The clone commit is the first commit of the cloned table, so set the endVersion to 0
            TransactionLogReader transactionLogReader = transactionLogReaderFactory.createReader(handle, tableCredentials);
            TransactionLogTail transactionLogTail = transactionLogReader.loadNewTail(session, Optional.empty(), Optional.of(0L), DataSize.ofBytes(0));
            List<Transaction> transactions = transactionLogTail.getTransactions();
            if (transactions.isEmpty()) {
                return Optional.empty();
            }

            try (Stream<DeltaLakeTransactionLogEntry> logEntries = transactions.getFirst().transactionEntries().getEntries(fileSystem)) {
                Optional<CommitInfoEntry> cloneCommit = logEntries
                        .map(DeltaLakeTransactionLogEntry::getCommitInfo)
                        .filter(Objects::nonNull)
                        .filter(commitInfoEntry -> commitInfoEntry.operation().equals("CLONE"))
                        .findFirst();
                if (cloneCommit.isEmpty()) {
                    return Optional.empty();
                }

                // It's the cloned table
                sourceTableName = cloneCommit.get().operationParameters().get("source");
                if (sourceTableName == null) {
                    throw new TrinoException(NOT_SUPPORTED, "Not support reading source table for cloned table with null source table name");
                }
            }
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }

        // Currently, only supports reading cloned tables where the "source" content in the cloned commit follows the pattern: catalog.schema.table.
        // Not support catalogs, schemas or tables containing dots
        // TODO: support reading catalogs, schemas or table names contain dots
        if (!sourceTableName.contains(".") || sourceTableName.split("\\.").length != 3) {
            throw new TrinoException(NOT_SUPPORTED, "Not support reading source table for cloned table by source table name:" + sourceTableName);
        }

        String[] names = sourceTableName.split("\\.");
        ConnectorTableHandle tableHandle = getTableHandle(session, new SchemaTableName(names[1], names[2]), Optional.empty(), Optional.empty());
        if (tableHandle == null) {
            throw new TrinoException(DELTA_LAKE_INVALID_TABLE, "Failed to get source table for cloned table by source table name: " + sourceTableName);
        }

        String tableLocation = checkValidTableHandle(tableHandle).getLocation();
        if (!tableLocation.endsWith("/")) {
            tableLocation += "/";
        }

        return Optional.of(tableLocation);
    }

    private Map<String, DeletionVectorEntry> loadDeletionVectors(ConnectorSession session, DeltaLakeTableHandle handle)
    {
        if (!isDeletionVectorSupported(handle.getProtocolEntry())) {
            return ImmutableMap.of();
        }

        ImmutableMap.Builder<String, DeletionVectorEntry> deletionVectors = ImmutableMap.builder();
        try (Stream<AddFileEntry> activeFiles = transactionLogAccess.getActiveFiles(session, handle, getTableCredentials(handle.toCredentialsHandle()), getSnapshot(session, handle))) {
            Iterator<AddFileEntry> addFileEntryIterator = activeFiles.iterator();
            while (addFileEntryIterator.hasNext()) {
                AddFileEntry addFileEntry = addFileEntryIterator.next();
                addFileEntry.getDeletionVector().ifPresent(deletionVector -> deletionVectors.put(addFileEntry.getPath(), deletionVector));
            }
        }
        // The latest deletion vector contains all the past deleted rows
        return deletionVectors.buildKeepingLast();
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle mergeTableHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        DeltaLakeMergeTableHandle mergeHandle = (DeltaLakeMergeTableHandle) mergeTableHandle;
        DeltaLakeTableHandle handle = mergeHandle.tableHandle();
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(handle.toCredentialsHandle());

        List<DeltaLakeMergeResult> mergeResults = fragments.stream()
                .map(Slice::getInput)
                .map(mergeResultJsonCodec::fromJson)
                .collect(toImmutableList());

        List<DataFileInfo> allFiles = mergeResults.stream()
                .map(DeltaLakeMergeResult::newFile)
                .flatMap(Optional::stream)
                .collect(toImmutableList());

        Optional<Long> checkpointInterval = handle.getMetadataEntry().getCheckpointInterval();

        AtomicReference<Long> attemptedVersion = new AtomicReference<>();
        long commitVersion;
        try {
            IsolationLevel isolationLevel = getIsolationLevel(handle.getMetadataEntry());
            AtomicReference<Long> readVersion = new AtomicReference<>(handle.getReadVersion());
            commitVersion = Failsafe.with(TRANSACTION_CONFLICT_RETRY_POLICY)
                    .get(context -> commitMergeOperation(session, mergeHandle, mergeResults, sourceTableHandles, isolationLevel, allFiles, readVersion, attemptedVersion, context.getAttemptCount()));
        }
        catch (RuntimeException e) {
            commitVersion = recoverOwnCommit(session, handle.getLocation(), tableCredentials, Optional.ofNullable(attemptedVersion.get()), allFiles, e);
        }
        try {
            enqueueUpdateInfo(
                    session,
                    handle.getSchemaName(),
                    handle.getTableName(),
                    commitVersion,
                    handle.getMetadataEntry().getSchemaString(),
                    Optional.ofNullable(handle.getMetadataEntry().getDescription()));

            writeCheckpointIfNeeded(session, handle.getSchemaTableName(), handle.getLocation(), tableCredentials, handle.getReadVersion(), checkpointInterval, commitVersion, Optional.empty(), Optional.empty());
        }
        catch (RuntimeException e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", e);
        }
        return Optional.empty();
    }

    private long commitMergeOperation(
            ConnectorSession session,
            DeltaLakeMergeTableHandle mergeHandle,
            List<DeltaLakeMergeResult> mergeResults,
            List<ConnectorTableHandle> sourceTableHandles,
            IsolationLevel isolationLevel,
            List<DataFileInfo> allFiles,
            AtomicReference<Long> readVersion,
            AtomicReference<Long> attemptedVersion,
            int attemptCount)
            throws IOException
    {
        Map<Boolean, List<DataFileInfo>> split = allFiles.stream()
                .collect(partitioningBy(dataFile -> dataFile.dataFileType() == DATA));

        List<DataFileInfo> newFiles = ImmutableList.copyOf(split.get(true));
        List<DataFileInfo> cdcFiles = ImmutableList.copyOf(split.get(false));

        DeltaLakeTableHandle handle = mergeHandle.tableHandle();
        String tableLocation = handle.getLocation();

        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(handle.toCredentialsHandle());
        TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, handle, tableCredentials);

        long createdTime = Instant.now().toEpochMilli();

        List<DeltaLakeTableHandle> sameAsTargetSourceTableHandles = getSameAsTargetSourceTableHandles(sourceTableHandles, handle.getSchemaTableName());
        List<TupleDomain<DeltaLakeColumnHandle>> enforcedSourcePartitionConstraints = sameAsTargetSourceTableHandles.stream()
                .map(DeltaLakeTableHandle::getEnforcedPartitionConstraint)
                .collect(toImmutableList());
        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
        long currentVersion = getMandatoryCurrentVersion(fileSystem, tableLocation, readVersion.get());
        if (checkForConcurrentTransactionConflicts(session, fileSystem, enforcedSourcePartitionConstraints, isolationLevel, currentVersion, readVersion, Optional.ofNullable(attemptedVersion.get()), handle.getLocation(), attemptCount)) {
            return attemptedVersion.get();
        }
        long commitVersion = currentVersion + 1;

        transactionLogWriter.appendCommitInfoEntry(getCommitInfoEntry(session, isolationLevel, commitVersion, createdTime, MERGE_OPERATION, handle.getReadVersion(), sameAsTargetSourceTableHandles.isEmpty()));
        // TODO: Delta writes another field "operationMetrics" (https://github.com/trinodb/trino/issues/12005)

        long writeTimestamp = Instant.now().toEpochMilli();

        ColumnMappingMode columnMappingMode = getColumnMappingMode(handle.getMetadataEntry(), handle.getProtocolEntry());
        List<String> partitionColumns = getPartitionColumns(
                handle.getMetadataEntry().getOriginalPartitionColumns(),
                mergeHandle.insertTableHandle().inputColumns(),
                columnMappingMode);

        if (!cdcFiles.isEmpty()) {
            appendCdcFilesInfos(transactionLogWriter, cdcFiles, partitionColumns);
        }

        Optional<String> cloneSourceTableLocation = mergeHandle.shallowCloneSourceTableLocation();
        for (DeltaLakeMergeResult mergeResult : mergeResults) {
            if (mergeResult.oldFile().isEmpty()) {
                continue;
            }

            String oldFile = cloneSourceTableLocation.isPresent() && mergeResult.oldFile().get().startsWith(cloneSourceTableLocation.get())
                    ? mergeResult.oldFile().get()
                    : toUriFormat(mergeResult.oldFile().get()); // Paths are RFC 2396 URI encoded

            transactionLogWriter.appendRemoveFileEntry(new RemoveFileEntry(oldFile, createPartitionValuesMap(partitionColumns, mergeResult.partitionValues()), writeTimestamp, true, mergeResult.oldDeletionVector()));
        }

        appendAddFileEntries(transactionLogWriter, newFiles, partitionColumns, getPhysicalColumnNames(mergeHandle.insertTableHandle().inputColumns()), true, cloneSourceTableLocation);

        attemptedVersion.set(commitVersion);
        transactionLogWriter.flush();
        return commitVersion;
    }

    private static Map<String, String> createPartitionValuesMap(List<String> partitionColumnNames, List<String> partitionValues)
    {
        checkArgument(partitionColumnNames.size() == partitionValues.size(), "partitionColumnNames and partitionValues sizes don't match");
        // using Hashmap because partition values can be null
        Map<String, String> partitionValuesMap = new HashMap<>();
        for (int i = 0; i < partitionColumnNames.size(); i++) {
            partitionValuesMap.put(partitionColumnNames.get(i), partitionValues.get(i));
        }
        return unmodifiableMap(partitionValuesMap);
    }

    private static Map<String, String> createPartitionValuesMap(Map<String, Optional<String>> canonicalPartitionValues)
    {
        // using Hashmap because partition values can be null
        Map<String, String> partitionValuesMap = new HashMap<>();
        for (Entry<String, Optional<String>> entry : canonicalPartitionValues.entrySet()) {
            partitionValuesMap.put(entry.getKey(), entry.getValue().orElse(null));
        }
        return unmodifiableMap(partitionValuesMap);
    }

    private static void appendCdcFilesInfos(
            TransactionLogWriter transactionLogWriter,
            List<DataFileInfo> cdcFilesInfos,
            List<String> partitionColumnNames)
    {
        for (DataFileInfo info : cdcFilesInfos) {
            Map<String, String> partitionValues = createPartitionValuesMap(partitionColumnNames, info.partitionValues());

            transactionLogWriter.appendCdcEntry(
                    new CdcEntry(
                            toUriFormat(info.path()),
                            partitionValues,
                            info.size()));
        }
    }

    @Override
    public Optional<ConnectorTableExecuteHandle> getTableHandleForExecute(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            ConnectorTableHandle connectorTableHandle,
            String procedureName,
            Map<String, Object> executeProperties,
            RetryMode retryMode)
    {
        DeltaLakeTableHandle tableHandle = checkValidTableHandle(connectorTableHandle);
        checkUnsupportedWriterFeatures(tableHandle.getProtocolEntry());

        DeltaLakeTableProcedureId procedureId;
        try {
            procedureId = DeltaLakeTableProcedureId.valueOf(procedureName);
        }
        catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown procedure '" + procedureName + "'");
        }

        return switch (procedureId) {
            case OPTIMIZE -> getTableHandleForOptimize(tableHandle, executeProperties);
        };
    }

    private Optional<ConnectorTableExecuteHandle> getTableHandleForOptimize(DeltaLakeTableHandle tableHandle, Map<String, Object> executeProperties)
    {
        checkWriteSupported(tableHandle);

        DataSize maxScannedFileSize = (DataSize) executeProperties.get("file_size_threshold");

        List<DeltaLakeColumnHandle> columns = getColumns(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry()).stream()
                .filter(column -> column.columnType() != SYNTHESIZED)
                .collect(toImmutableList());

        return Optional.of(new DeltaLakeTableExecuteHandle(
                tableHandle.getSchemaTableName(),
                OPTIMIZE,
                new DeltaTableOptimizeHandle(
                        tableHandle.getMetadataEntry(),
                        tableHandle.getProtocolEntry(),
                        columns,
                        tableHandle.getMetadataEntry().getOriginalPartitionColumns(),
                        maxScannedFileSize,
                        Optional.empty(),
                        tableHandle.toCredentialsHandle()),
                tableHandle.getLocation()));
    }

    @Override
    public Optional<ConnectorTableLayout> getLayoutForTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle)
    {
        DeltaLakeTableExecuteHandle executeHandle = (DeltaLakeTableExecuteHandle) tableExecuteHandle;
        return switch (executeHandle.procedureId()) {
            case OPTIMIZE -> getLayoutForOptimize(executeHandle);
        };
    }

    private Optional<ConnectorTableLayout> getLayoutForOptimize(DeltaLakeTableExecuteHandle executeHandle)
    {
        DeltaTableOptimizeHandle optimizeHandle = (DeltaTableOptimizeHandle) executeHandle.procedureHandle();
        List<String> partitionColumnNames = optimizeHandle.getMetadataEntry().getLowercasePartitionColumns();
        if (partitionColumnNames.isEmpty()) {
            return Optional.empty();
        }
        Map<String, DeltaLakeColumnHandle> columnsByName = optimizeHandle.getTableColumns().stream()
                .collect(toImmutableMap(column -> column.columnName().toLowerCase(ENGLISH), identity()));
        ImmutableList.Builder<DeltaLakeColumnHandle> partitioningColumns = ImmutableList.builder();
        for (String columnName : partitionColumnNames) {
            partitioningColumns.add(columnsByName.get(columnName));
        }
        DeltaLakePartitioningHandle partitioningHandle = new DeltaLakePartitioningHandle(partitioningColumns.build());
        return Optional.of(new ConnectorTableLayout(partitioningHandle, partitionColumnNames, true));
    }

    @Override
    public BeginTableExecuteResult<ConnectorTableExecuteHandle, ConnectorTableHandle> beginTableExecute(
            ConnectorSession session,
            ConnectorTableExecuteHandle tableExecuteHandle,
            ConnectorTableHandle updatedSourceTableHandle)
    {
        DeltaLakeTableExecuteHandle executeHandle = (DeltaLakeTableExecuteHandle) tableExecuteHandle;
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) updatedSourceTableHandle;
        return switch (executeHandle.procedureId()) {
            case OPTIMIZE -> beginOptimize(session, executeHandle, table);
        };
    }

    private BeginTableExecuteResult<ConnectorTableExecuteHandle, ConnectorTableHandle> beginOptimize(
            ConnectorSession session,
            DeltaLakeTableExecuteHandle executeHandle,
            DeltaLakeTableHandle table)
    {
        DeltaTableOptimizeHandle optimizeHandle = (DeltaTableOptimizeHandle) executeHandle.procedureHandle();

        checkWriteAllowed(session, table);
        checkSupportedWriterVersion(table);

        return new BeginTableExecuteResult<>(
                executeHandle.withProcedureHandle(
                        optimizeHandle.withCurrentVersion(table.getReadVersion())),
                table.forOptimize(true, optimizeHandle.getMaxScannedFileSize()));
    }

    @Override
    public Map<String, Long> finishTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle, Collection<Slice> fragments, List<Object> splitSourceInfo)
    {
        DeltaLakeTableExecuteHandle executeHandle = (DeltaLakeTableExecuteHandle) tableExecuteHandle;
        return switch (executeHandle.procedureId()) {
            case OPTIMIZE -> finishOptimize(session, executeHandle, fragments, splitSourceInfo);
            default -> throw new IllegalArgumentException("Unknown procedure '" + executeHandle.procedureId() + "'");
        };
    }

    private Map<String, Long> finishOptimize(ConnectorSession session, DeltaLakeTableExecuteHandle executeHandle, Collection<Slice> fragments, List<Object> splitSourceInfo)
    {
        DeltaTableOptimizeHandle optimizeHandle = (DeltaTableOptimizeHandle) executeHandle.procedureHandle();
        String tableLocation = executeHandle.tableLocation();
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(optimizeHandle.getCredentialsHandle());

        // paths to be deleted
        Set<DeltaLakeScannedDataFile> scannedDataFiles = splitSourceInfo.stream()
                .map(DeltaLakeScannedDataFile.class::cast)
                .collect(toImmutableSet());

        // files to be added
        List<DataFileInfo> dataFileInfos = fragments.stream()
                .map(Slice::getInput)
                .map(dataFileInfoCodec::fromJson)
                .collect(toImmutableList());

        AtomicReference<Long> attemptedVersion = new AtomicReference<>();
        long commitVersion;
        try {
            IsolationLevel isolationLevel = getIsolationLevel(optimizeHandle.getMetadataEntry());
            AtomicReference<Long> readVersion = new AtomicReference<>(optimizeHandle.getCurrentVersion().orElseThrow(() -> new IllegalArgumentException("currentVersion not set")));
            commitVersion = Failsafe.with(TRANSACTION_CONFLICT_RETRY_POLICY)
                    .get(context -> commitOptimizeOperation(session, optimizeHandle, tableCredentials, isolationLevel, tableLocation, scannedDataFiles, dataFileInfos, readVersion, attemptedVersion, context.getAttemptCount()));
        }
        catch (Exception e) {
            commitVersion = recoverOwnCommit(session, tableLocation, tableCredentials, Optional.ofNullable(attemptedVersion.get()), dataFileInfos, e);
        }
        try {
            enqueueUpdateInfo(
                    session,
                    executeHandle.schemaTableName().getSchemaName(),
                    executeHandle.schemaTableName().getTableName(),
                    commitVersion,
                    optimizeHandle.getMetadataEntry().getSchemaString(),
                    Optional.ofNullable(optimizeHandle.getMetadataEntry().getDescription()));
            Optional<Long> checkpointInterval = Optional.of(1L); // force checkpoint
            writeCheckpointIfNeeded(
                    session,
                    executeHandle.schemaTableName(),
                    executeHandle.tableLocation(),
                    tableCredentials,
                    optimizeHandle.getCurrentVersion().orElseThrow(),
                    checkpointInterval,
                    commitVersion,
                    Optional.empty(),
                    Optional.empty());
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", e);
        }
        long removedDeletionVectors = scannedDataFiles.stream()
                .map(file -> file.deletionVector().map(DeletionVectorEntry::uniqueId))
                .flatMap(Optional::stream)
                .distinct()
                .count();
        return ImmutableMap.<String, Long>builder()
                .put("rewritten_data_files_count", (long) scannedDataFiles.size())
                .put("removed_deletion_vectors_count", removedDeletionVectors)
                .put("added_data_files_count", (long) dataFileInfos.size())
                .buildOrThrow();
    }

    private long commitOptimizeOperation(
            ConnectorSession session,
            DeltaTableOptimizeHandle optimizeHandle,
            Optional<DeltaLakeTableCredentials> tableCredentials,
            IsolationLevel isolationLevel,
            String tableLocation,
            Set<DeltaLakeScannedDataFile> scannedDataFiles,
            List<DataFileInfo> dataFileInfos,
            AtomicReference<Long> readVersion,
            AtomicReference<Long> attemptedVersion,
            int attemptCount)
            throws IOException
    {
        TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, tableLocation, optimizeHandle.getMetadataEntry(), optimizeHandle.getProtocolEntry(), tableCredentials);

        long createdTime = Instant.now().toEpochMilli();
        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
        long currentVersion = getMandatoryCurrentVersion(fileSystem, tableLocation, readVersion.get());
        if (checkForConcurrentOptimizeConflicts(session, fileSystem, scannedDataFiles, currentVersion, readVersion, Optional.ofNullable(attemptedVersion.get()), tableLocation, attemptCount)) {
            return attemptedVersion.get();
        }
        long commitVersion = currentVersion + 1;
        transactionLogWriter.appendCommitInfoEntry(getCommitInfoEntry(
                session,
                isolationLevel,
                commitVersion,
                createdTime,
                OPTIMIZE_OPERATION,
                optimizeHandle.getCurrentVersion().orElseThrow(() -> new IllegalArgumentException("currentVersion not set")),
                false));
        // TODO: Delta writes another field "operationMetrics" that I haven't
        //   seen before. It contains delete/update metrics. Investigate/include it.

        long writeTimestamp = Instant.now().toEpochMilli();

        for (DeltaLakeScannedDataFile scannedFile : scannedDataFiles) {
            String relativePath = relativePath(tableLocation, scannedFile.path());
            Map<String, Optional<String>> canonicalPartitionValues = scannedFile.partitionKeys();
            transactionLogWriter.appendRemoveFileEntry(new RemoveFileEntry(
                    toUriFormat(relativePath),
                    createPartitionValuesMap(canonicalPartitionValues),
                    writeTimestamp,
                    false,
                    scannedFile.deletionVector()));
        }

        // Note: during writes we want to preserve original case of partition columns
        List<String> partitionColumns = getPartitionColumns(
                optimizeHandle.getMetadataEntry().getOriginalPartitionColumns(),
                optimizeHandle.getTableColumns(),
                getColumnMappingMode(optimizeHandle.getMetadataEntry(), optimizeHandle.getProtocolEntry()));
        appendAddFileEntries(transactionLogWriter, dataFileInfos, partitionColumns, getPhysicalColumnNames(optimizeHandle.getTableColumns()), false);

        attemptedVersion.set(commitVersion);
        transactionLogWriter.flush();
        return commitVersion;
    }

    private void checkWriteAllowed(ConnectorSession session, DeltaLakeTableHandle table)
    {
        if (!allowWrite(session, table)) {
            String fileSystem = Location.of(table.getLocation()).scheme().orElse("unknown");
            throw new TrinoException(
                    NOT_SUPPORTED,
                    format("Writes are not enabled on the %1$s filesystem in order to avoid eventual data corruption which may be caused by concurrent data modifications on the table. " +
                            "Writes to the %1$s filesystem can be however enabled with the '%2$s' configuration property.", fileSystem, ENABLE_NON_CONCURRENT_WRITES_CONFIGURATION_KEY));
        }
    }

    private boolean allowWrite(ConnectorSession session, DeltaLakeTableHandle tableHandle)
    {
        try {
            boolean requiresOptIn = transactionLogWriterFactory.createWriter(session, tableHandle, getTableCredentials(tableHandle.toCredentialsHandle())).isUnsafe();
            return !requiresOptIn || unsafeWritesEnabled;
        }
        catch (TrinoException e) {
            if (e.getErrorCode() == NOT_SUPPORTED.toErrorCode()) {
                return false;
            }
            throw e;
        }
    }

    private void checkWriteSupported(DeltaLakeTableHandle handle)
    {
        checkSupportedWriterVersion(handle);
        checkUnsupportedGeneratedColumns(handle.getMetadataEntry());
        ColumnMappingMode columnMappingMode = getColumnMappingMode(handle.getMetadataEntry(), handle.getProtocolEntry());
        if (!(columnMappingMode == NONE || columnMappingMode == ColumnMappingMode.NAME || columnMappingMode == ColumnMappingMode.ID)) {
            throw new TrinoException(NOT_SUPPORTED, "Writing with column mapping %s is not supported".formatted(columnMappingMode));
        }
        if (getColumnIdentities(handle.getMetadataEntry(), handle.getProtocolEntry()).values().stream().anyMatch(identity -> identity)) {
            throw new TrinoException(NOT_SUPPORTED, "Writing to tables with identity columns is not supported");
        }
        checkUnsupportedUniversalFormat(handle.getMetadataEntry());
        checkUnsupportedWriterFeatures(handle.getProtocolEntry());
    }

    public static void checkUnsupportedUniversalFormat(MetadataEntry metadataEntry)
    {
        List<String> universalFormats = enabledUniversalFormats(metadataEntry);
        if (!universalFormats.isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported universal formats: " + universalFormats);
        }
    }

    private static void checkUnsupportedWriterFeatures(ProtocolEntry protocolEntry)
    {
        Set<String> unsupportedWriterFeatures = unsupportedWriterFeatures(protocolEntry.writerFeatures().orElse(ImmutableSet.of()));
        if (!unsupportedWriterFeatures.isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported writer features: " + unsupportedWriterFeatures);
        }
    }

    private static void checkColumnNotReferencedByCheckConstraints(MetadataEntry metadataEntry, ProtocolEntry protocolEntry, String columnName, String operation)
    {
        for (Entry<String, String> constraint : getCheckConstraints(metadataEntry, protocolEntry).entrySet()) {
            String constraintName = constraint.getKey().substring(CHECK_CONSTRAINT_KEY_PREFIX.length());
            Set<String> referencedColumns;
            try {
                referencedColumns = SparkExpressionParser.getReferencedColumnNames(constraint.getValue());
            }
            catch (ParsingException e) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Cannot %s column '%s' because the columns referenced by CHECK constraint '%s' cannot be determined".formatted(operation, columnName, constraintName),
                        e);
            }
            if (referencedColumns.stream().anyMatch(columnName::equalsIgnoreCase)) {
                throw new TrinoException(NOT_SUPPORTED, "Cannot %s column '%s' referenced by CHECK constraint '%s'".formatted(operation, columnName, constraintName));
            }
        }
    }

    private void checkUnsupportedGeneratedColumns(MetadataEntry metadataEntry)
    {
        Map<String, String> columnGeneratedExpressions = getGeneratedColumnExpressions(metadataEntry);
        if (!columnGeneratedExpressions.isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Writing to tables with generated columns is not supported");
        }
    }

    private void checkSupportedWriterVersion(DeltaLakeTableHandle handle)
    {
        int requiredWriterVersion = handle.getProtocolEntry().minWriterVersion();
        if (requiredWriterVersion > MAX_WRITER_VERSION) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    format("Table %s requires Delta Lake writer version %d which is not supported", handle.getSchemaTableName(), requiredWriterVersion));
        }
    }

    private ProtocolEntry protocolEntryForTable(ProtocolEntry.Builder builder, ConnectorTableMetadata tableMetadata)
    {
        Map<String, Object> properties = tableMetadata.getProperties();
        return protocolEntry(
                builder,
                tableMetadata.getColumns().stream().map(ColumnMetadata::getType).collect(toImmutableList()),
                getChangeDataFeedEnabled(properties),
                getColumnMappingMode(properties),
                getDeletionVectorsEnabled(properties));
    }

    private ProtocolEntry protocolEntry(
            ProtocolEntry.Builder protocolEntry,
            List<Type> columnTypes,
            Optional<Boolean> changeDataFeedEnabled,
            ColumnMappingMode columnMappingMode,
            boolean deletionVectorsEnabled)
    {
        if (changeDataFeedEnabled.isPresent() && changeDataFeedEnabled.get()) {
            protocolEntry.enableChangeDataFeed();
        }
        if (columnMappingMode == ID || columnMappingMode == NAME) {
            protocolEntry.enableColumnMapping();
        }
        if (columnTypes.stream().anyMatch(type -> containsType(type, TimestampType.class::isInstance))) {
            protocolEntry.enableTimestampNtz();
        }
        if (columnTypes.stream().anyMatch(type -> containsType(type, VARIANT::equals))) {
            protocolEntry.enableVariantType();
        }
        if (deletionVectorsEnabled) {
            protocolEntry.enableDeletionVector();
        }
        return protocolEntry.build();
    }

    private long getLastCheckpointVersion(ConnectorSession session, SchemaTableName table, String tableLocation, long readVersion, Optional<DeltaLakeTableCredentials> tableCredentials)
    {
        QueriedTable queriedTable = new QueriedTable(table, readVersion);
        if (queriedSnapshots.containsKey(queriedTable)) {
            return queriedSnapshots.get(queriedTable).getLastCheckpointVersion().orElse(0L);
        }

        Optional<LastCheckpoint> lastCheckpoint = readLastCheckpoint(fileSystemFactory.create(session, tableCredentials), tableLocation);
        return lastCheckpoint.map(LastCheckpoint::version).orElse(0L);
    }

    private void writeCheckpointIfNeeded(
            ConnectorSession session,
            SchemaTableName table,
            String tableLocation,
            Optional<DeltaLakeTableCredentials> tableCredentials,
            long readVersion,
            Optional<Long> checkpointInterval,
            long newVersion,
            Optional<List<DeltaLakeColumnHandle>> existingColumns,
            Optional<List<DeltaLakeColumnHandle>> newColumns)
    {
        try {
            // We are writing checkpoint synchronously. It should not be long lasting operation for tables where transaction log is not humongous.
            // Tables with really huge transaction logs would behave poorly in read flow already.
            if (isCheckpointNeeded(
                    session,
                    table,
                    tableLocation,
                    tableCredentials,
                    readVersion,
                    checkpointInterval,
                    newVersion,
                    existingColumns,
                    newColumns)) {
                writeCheckpoint(session, table, tableLocation, tableCredentials, newVersion);
            }
        }
        catch (Exception e) {
            // We can't fail here as transaction was already committed, in case of INSERT this could result
            // in inserting data twice if client saw an error and decided to retry
            LOG.error(e, "Failed to write checkpoint for table %s for version %s", table, newVersion);
        }
    }

    private boolean isCheckpointNeeded(
            ConnectorSession session,
            SchemaTableName table,
            String tableLocation,
            Optional<DeltaLakeTableCredentials> tableCredentials,
            long readVersion,
            Optional<Long> checkpointInterval,
            long newVersion,
            Optional<List<DeltaLakeColumnHandle>> existingColumns,
            Optional<List<DeltaLakeColumnHandle>> newColumns)
    {
        // If columns have changed: we need to write a new checkpoint regardless of interval
        if (columnChangeRequiresCheckpoint(existingColumns, newColumns)) {
            return true;
        }

        // If we've reached the checkpoint writing interval: we need to write a checkpoint
        // TODO: There is a race possibility here(https://github.com/trinodb/trino/issues/12004),
        // which may result in us not writing checkpoints at exactly the planned frequency.
        // The snapshot obtained above may already be on a version higher than `newVersion` because some other transaction could have just been committed.
        // This does not pose correctness issue but may be confusing if someone looks into transaction log.
        // To fix that we should allow for getting snapshot for given version.
        long lastCheckpointVersion = getLastCheckpointVersion(session, table, tableLocation, readVersion, tableCredentials);
        return newVersion - lastCheckpointVersion >= checkpointInterval.orElse(defaultCheckpointInterval);
    }

    private void writeCheckpoint(ConnectorSession session, SchemaTableName table, String tableLocation, Optional<DeltaLakeTableCredentials> tableCredentials, long newVersion)
            throws IOException
    {
        TransactionLogReader transactionLogReader = new FileSystemTransactionLogReader(tableLocation, tableCredentials, fileSystemFactory);
        TableSnapshot snapshot = transactionLogAccess.loadSnapshot(session, transactionLogReader, table, tableLocation, Optional.of(newVersion), tableCredentials);
        checkpointWriterManager.writeCheckpoint(session, snapshot, tableCredentials);
    }

    private static boolean columnChangeRequiresCheckpoint(
            Optional<List<DeltaLakeColumnHandle>> existingColumns,
            Optional<List<DeltaLakeColumnHandle>> newColumns)
    {
        if (existingColumns.isEmpty() || newColumns.isEmpty()) {
            return false;
        }
        Map<String, Type> newColumnHandles = newColumns.get().stream()
                .filter(column -> !isMetadataColumnHandle(column))
                .collect(toImmutableMap(DeltaLakeColumnHandle::columnName, DeltaLakeColumnHandle::type));

        for (DeltaLakeColumnHandle existingColumn : existingColumns.get()) {
            if (isMetadataColumnHandle(existingColumn)) {
                continue;
            }

            if (!newColumnHandles.containsKey(existingColumn.columnName())) {
                // remove/rename column requires creating a new checkpoint file
                return true;
            }
            Type newType = newColumnHandles.get(existingColumn.columnName());
            if (!existingColumn.type().equals(newType)) {
                return true;
            }
        }
        return false;
    }

    private void cleanupFailedWrite(ConnectorSession session, String tableLocation, Optional<DeltaLakeTableCredentials> tableCredentials, List<DataFileInfo> dataFiles)
    {
        Location location = Location.of(tableLocation);
        List<Location> filesToDelete = dataFiles.stream()
                // DataFileInfo entries with a deletion vector reference existing source files,
                // so clean up the newly written sidecar instead of the active data file.
                .map(info -> info.deletionVector()
                        .map(deletionVector -> location.appendPath(toFileName(deletionVector.pathOrInlineDv())))
                        .orElseGet(() -> location.appendPath(info.path())))
                .collect(toImmutableList());
        try {
            TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
            fileSystem.deleteFiles(filesToDelete);
        }
        catch (Exception e) {
            // Can be safely ignored since a VACUUM from DeltaLake will take care of such orphaned files
            LOG.warn(e, "Failed cleanup of leftover files from failed write, files are: %s", filesToDelete);
        }
    }

    @Override
    public Optional<Object> getInfo(ConnectorSession session, ConnectorTableHandle table)
    {
        DeltaLakeTableHandle handle = (DeltaLakeTableHandle) table;
        boolean isPartitioned = !handle.getMetadataEntry().getLowercasePartitionColumns().isEmpty();
        return Optional.of(new DeltaLakeInputInfo(isPartitioned, handle.getReadVersion()));
    }

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LocatedTableHandle handle = (LocatedTableHandle) tableHandle;
        checkDroppable(handle);
        checkNotChangedConcurrently(session, handle);
        boolean deleteData = handle.managed();
        metastore.dropTable(handle.schemaTableName(), handle.location(), deleteData);
        if (deleteData) {
            try {
                fileSystemFactory.create(session, getTableCredentials(handle.toCredentialsHandle())).deleteDirectory(Location.of(handle.location()));
            }
            catch (IOException e) {
                throw new TrinoException(DELTA_LAKE_FILESYSTEM_ERROR, format("Failed to delete directory %s of the table %s", handle.location(), handle.schemaTableName()), e);
            }
        }
        // As a precaution, clear the caches
        statisticsAccess.invalidateCache(handle.schemaTableName(), Optional.of(handle.location()));
        tableStatisticsProvider.invalidateCache(handle.schemaTableName(), Optional.of(handle.location()));
        transactionLogAccess.invalidateCache(handle.schemaTableName(), Optional.of(handle.location()));
    }

    private static void checkDroppable(LocatedTableHandle handle)
    {
        if (handle instanceof DeltaLakeTableHandle deltaLakeTableHandle) {
            checkUnsupportedUniversalFormat(deltaLakeTableHandle.getMetadataEntry());
        }
        if (handle instanceof CorruptedDeltaLakeTableHandle corruptedTableHandle && !corruptedTableHandle.droppable()) {
            throw corruptedTableHandle.createException();
        }
    }

    /// The handle can be older than the current table of the same name, because it can come from a metastore cache, and because
    /// DROP SCHEMA CASCADE resolves all handles before the first drop. Its location may meanwhile belong to a renamed table.
    private void checkNotChangedConcurrently(ConnectorSession session, LocatedTableHandle handle)
    {
        SchemaTableName tableName = handle.schemaTableName();
        Table currentTable = tableOperationsProvider.createTableOperations(session).fetchCurrentTable(tableName)
                .orElseThrow(() -> new TableNotFoundException(tableName));
        boolean changed;
        try {
            DeltaMetastoreTable currentDeltaTable = convertToDeltaMetastoreTable(currentTable);
            changed = !currentDeltaTable.location().equals(handle.location()) || currentDeltaTable.tableType() != handle.tableType();
        }
        catch (TrinoException _) {
            // Replaced with something that is not a valid Delta Lake table
            changed = true;
        }
        if (changed) {
            throw new TrinoException(TRANSACTION_CONFLICT, format("Table %s was changed concurrently and was not dropped", tableName));
        }
    }

    @Override
    public void renameTable(ConnectorSession session, ConnectorTableHandle tableHandle, SchemaTableName newTableName)
    {
        DeltaLakeTableHandle handle = checkValidTableHandle(tableHandle);
        DeltaMetastoreTable table = metastore.getTable(handle.getSchemaName(), handle.getTableName())
                .orElseThrow(() -> new TableNotFoundException(handle.getSchemaTableName()));
        if (table.tableType().isManaged() && !allowManagedTableRename) {
            throw new TrinoException(NOT_SUPPORTED, "Renaming managed tables is not allowed with current metastore configuration");
        }
        metastore.renameTable(handle.getSchemaTableName(), newTableName);
    }

    private CommitInfoEntry getCommitInfoEntry(
            ConnectorSession session,
            IsolationLevel isolationLevel,
            long commitVersion,
            long createdTime,
            String operation,
            long readVersion,
            boolean isBlindAppend)
    {
        return new CommitInfoEntry(
                commitVersion,
                OptionalLong.empty(), // TODO: support write inCommitTimestamp
                createdTime,
                session.getUser(),
                session.getUser(),
                operation,
                ImmutableMap.of("queryId", session.getQueryId()),
                null,
                null,
                "trino-" + nodeVersion + "-" + nodeId,
                readVersion,
                isolationLevel.getValue(),
                Optional.of(isBlindAppend),
                ImmutableMap.of());
    }

    @Override
    public void setTableProperties(ConnectorSession session, ConnectorTableHandle tableHandle, Map<String, Optional<Object>> properties)
    {
        DeltaLakeTableHandle handle = checkValidTableHandle(tableHandle);
        Set<String> unsupportedProperties = difference(properties.keySet(), UPDATABLE_TABLE_PROPERTIES);
        if (!unsupportedProperties.isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "The following properties cannot be updated: " + String.join(", ", unsupportedProperties));
        }
        checkSupportedWriterVersion(handle);
        checkUnsupportedWriterFeatures(handle.getProtocolEntry());

        ProtocolEntry currentProtocolEntry = handle.getProtocolEntry();
        ProtocolEntry.Builder protocolEntryBuilder = ProtocolEntry.builder(currentProtocolEntry);

        long createdTime = Instant.now().toEpochMilli();

        Map<String, String> configuration = new HashMap<>(handle.getMetadataEntry().getConfiguration());
        boolean metadataUpdated = false;
        if (properties.containsKey(CHANGE_DATA_FEED_ENABLED_PROPERTY)) {
            boolean changeDataFeedEnabled = (Boolean) properties.get(CHANGE_DATA_FEED_ENABLED_PROPERTY)
                    .orElseThrow(() -> new IllegalArgumentException("The change_data_feed_enabled property cannot be empty"));
            if (changeDataFeedEnabled) {
                Set<String> columnNames = getColumns(handle.getMetadataEntry(), handle.getProtocolEntry()).stream().map(DeltaLakeColumnHandle::baseColumnName).collect(toImmutableSet());
                Set<String> conflicts = Sets.intersection(columnNames, CHANGE_DATA_FEED_COLUMN_NAMES);
                if (!conflicts.isEmpty()) {
                    throw new TrinoException(NOT_SUPPORTED, "Unable to enable change data feed because table contains %s columns".formatted(conflicts));
                }
                protocolEntryBuilder.enableChangeDataFeed();
            }
            configuration.put(DELTA_CHANGE_DATA_FEED_ENABLED_PROPERTY, String.valueOf(changeDataFeedEnabled));
            metadataUpdated = true;
        }
        if (properties.containsKey(OBJECT_STORE_LAYOUT_ENABLED_PROPERTY)) {
            boolean objectStoreLayoutEnabled = (Boolean) properties.get(OBJECT_STORE_LAYOUT_ENABLED_PROPERTY)
                    .orElseThrow(() -> new IllegalArgumentException("The object_store_layout_enabled property cannot be empty"));
            configuration.put(DELTA_RANDOMIZE_FILE_PREFIXES_PROPERTY, String.valueOf(objectStoreLayoutEnabled));
            metadataUpdated = true;
        }
        Optional<MetadataEntry> metadataEntry = metadataUpdated
                ? Optional.of(buildMetadataEntry(handle.getMetadataEntry(), configuration, createdTime))
                : Optional.empty();

        long readVersion = handle.getReadVersion();
        long commitVersion = readVersion + 1;

        ProtocolEntry newProtocolEntry = protocolEntryBuilder.build();
        Optional<ProtocolEntry> protocolEntry = newProtocolEntry.equals(currentProtocolEntry) ? Optional.empty() : Optional.of(newProtocolEntry);

        try {
            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, handle, getTableCredentials(handle.toCredentialsHandle()));
            transactionLogWriter.appendCommitInfoEntry(getCommitInfoEntry(session, IsolationLevel.WRITESERIALIZABLE, commitVersion, createdTime, SET_TBLPROPERTIES_OPERATION, readVersion, true));
            protocolEntry.ifPresent(transactionLogWriter::appendProtocolEntry);

            metadataEntry.ifPresent(transactionLogWriter::appendMetadataEntry);

            transactionLogWriter.flush();
            enqueueUpdateInfo(
                    session,
                    handle.getSchemaName(),
                    handle.getTableName(),
                    commitVersion,
                    metadataEntry.orElseThrow().getSchemaString(),
                    Optional.ofNullable(metadataEntry.orElseThrow().getDescription()));
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", e);
        }
    }

    private MetadataEntry buildMetadataEntry(MetadataEntry metadataEntry, Map<String, String> configuration, long createdTime)
    {
        return new MetadataEntry(
                metadataEntry.getId(),
                metadataEntry.getName(),
                metadataEntry.getDescription(),
                metadataEntry.getFormat(),
                metadataEntry.getSchemaString(),
                metadataEntry.getOriginalPartitionColumns(),
                configuration,
                createdTime);
    }

    @Override
    public Map<String, Object> getSchemaProperties(ConnectorSession session, String schemaName)
    {
        if (isHiveSystemSchema(schemaName)) {
            throw new TrinoException(NOT_SUPPORTED, "Schema properties are not supported for system schema: " + schemaName);
        }
        return metastore.getDatabase(schemaName)
                .map(DeltaLakeSchemaProperties::fromDatabase)
                .orElseThrow(() -> new SchemaNotFoundException(schemaName));
    }

    @Override
    public void createView(ConnectorSession session, SchemaTableName viewName, ConnectorViewDefinition definition, Map<String, Object> viewProperties, boolean replace)
    {
        checkArgument(viewProperties.isEmpty(), "This connector does not support creating views with properties");
        trinoViewHiveMetastore.createView(session, viewName, definition, replace);
    }

    @Override
    public void dropView(ConnectorSession session, SchemaTableName viewName)
    {
        trinoViewHiveMetastore.dropView(viewName);
    }

    @Override
    public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> schemaName)
    {
        return trinoViewHiveMetastore.listViews(schemaName);
    }

    @Override
    public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> schemaName)
    {
        return trinoViewHiveMetastore.getViews(schemaName);
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
    {
        return trinoViewHiveMetastore.getView(viewName);
    }

    private void setRollback(Runnable action)
    {
        checkState(rollbackAction.compareAndSet(null, action), "rollback action is already set");
    }

    public static String toUriFormat(String path)
    {
        verify(!path.startsWith("/") && !path.contains(":/"), "unexpected path: %s", path);
        try {
            return new URI(null, null, path, null).toString();
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid path: " + path, e);
        }
    }

    static String relativePath(String basePath, String path)
    {
        String basePathDirectory = basePath.endsWith("/") ? basePath : basePath + "/";
        checkArgument(path.startsWith(basePathDirectory) && (path.length() > basePathDirectory.length()),
                "path [%s] must be a subdirectory of basePath [%s]",
                path,
                basePath);
        return path.substring(basePathDirectory.length());
    }

    public void rollback()
    {
        // The actions are responsible for cleanup in case operation is aborted.
        // So far this is used by CTAS flow which does not require an explicit commit operation therefore
        // DeltaLakeMetadata does not define a commit() method.
        Optional.ofNullable(rollbackAction.getAndSet(null)).ifPresent(Runnable::run);
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle handle, Constraint constraint)
    {
        DeltaLakeTableHandle tableHandle = (DeltaLakeTableHandle) handle;
        SchemaTableName tableName = tableHandle.getSchemaTableName();

        checkArgument(constraint.getSummary().getDomains().isPresent(), "constraint summary is NONE");

        UtcConstraintExtractor.ExtractionResult extractionResult = extractTupleDomain(constraint);
        TupleDomain<ColumnHandle> predicate = extractionResult.tupleDomain();
        Map<String, ColumnHandle> assignments = constraint.getAssignments();
        ConnectorExpressionEvaluator.Prepared prepared = evaluator.prepare(session, constraint.getExpression());

        if (predicate.isAll() && Constant.TRUE.equals(constraint.getExpression())) {
            return Optional.empty();
        }

        TupleDomain<DeltaLakeColumnHandle> newEnforcedConstraint;
        TupleDomain<DeltaLakeColumnHandle> newUnenforcedConstraint;
        TupleDomain<DeltaLakeColumnHandle> newRemainingConstraint;
        Set<DeltaLakeColumnHandle> newConstraintColumns;
        if (predicate.isNone()) {
            // Engine does not pass none Constraint.summary. It can become none when combined with the expression and connector's domain knowledge.
            newEnforcedConstraint = TupleDomain.none();
            newUnenforcedConstraint = TupleDomain.all();
            newRemainingConstraint = TupleDomain.all();
            newConstraintColumns = prepared.getArguments().stream()
                    .map(assignments::get)
                    .map(DeltaLakeColumnHandle.class::cast)
                    .collect(toImmutableSet());
        }
        else {
            Set<DeltaLakeColumnHandle> partitionColumns = ImmutableSet.copyOf(extractPartitionColumns(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry(), typeManager));
            Map<ColumnHandle, Domain> constraintDomains = predicate.getDomains().orElseThrow();

            ImmutableMap.Builder<DeltaLakeColumnHandle, Domain> enforceableDomains = ImmutableMap.builder();
            ImmutableMap.Builder<DeltaLakeColumnHandle, Domain> unenforceableDomains = ImmutableMap.builder();
            ImmutableMap.Builder<DeltaLakeColumnHandle, Domain> remainingDomains = ImmutableMap.builder();
            ImmutableSet.Builder<DeltaLakeColumnHandle> constraintColumns = ImmutableSet.builder();
            // We need additional field to track partition columns used in queries as enforceDomains seem to be not catching
            // cases when partition columns is used within complex filter as 'partitionColumn % 2 = 0'
            prepared.getArguments().stream()
                    .map(assignments::get)
                    .map(DeltaLakeColumnHandle.class::cast)
                    .forEach(constraintColumns::add);
            for (Entry<ColumnHandle, Domain> domainEntry : constraintDomains.entrySet()) {
                DeltaLakeColumnHandle column = (DeltaLakeColumnHandle) domainEntry.getKey();
                if (isMetadataColumnHandle(column)) {
                    unenforceableDomains.put(column, domainEntry.getValue());
                }
                else if (!partitionColumns.contains(column)) {
                    unenforceableDomains.put(column, domainEntry.getValue());
                    // the column can not be pusheddown
                    remainingDomains.put(column, domainEntry.getValue());
                }
                else {
                    enforceableDomains.put(column, domainEntry.getValue());
                }
                constraintColumns.add(column);
            }

            newEnforcedConstraint = TupleDomain.withColumnDomains(enforceableDomains.buildOrThrow());
            newUnenforcedConstraint = TupleDomain.withColumnDomains(unenforceableDomains.buildOrThrow());
            newRemainingConstraint = TupleDomain.withColumnDomains(remainingDomains.buildOrThrow());
            newConstraintColumns = constraintColumns.build();
        }

        DeltaLakeTableHandle newHandle = new DeltaLakeTableHandle(
                tableName.getSchemaName(),
                tableName.getTableName(),
                tableHandle.tableType(),
                tableHandle.getLocation(),
                tableHandle.getMetadataEntry(),
                tableHandle.getProtocolEntry(),
                // Do not simplify the enforced constraint, the connector is guaranteeing the constraint will be applied as is.
                // The engine still checks the unenforced constraint, except for metadata columns, so do not simplify their domains either.
                tableHandle.getEnforcedPartitionConstraint()
                        .intersect(newEnforcedConstraint),
                tableHandle.getNonPartitionConstraint()
                        .intersect(newUnenforcedConstraint)
                        .transformDomains((column, domain) -> isMetadataColumnHandle(column) ? domain : domain.simplify(domainCompactionThreshold))
                        .intersect(tableHandle.getNonPartitionConstraint()),
                Sets.union(tableHandle.getConstraintColumns(), newConstraintColumns),
                tableHandle.isMerge(),
                tableHandle.getProjectedColumns(),
                Optional.empty(),
                false,
                false,
                Optional.empty(),
                tableHandle.getReadVersion(),
                tableHandle.isTimeTravel());

        if (tableHandle.getEnforcedPartitionConstraint().equals(newHandle.getEnforcedPartitionConstraint()) &&
                tableHandle.getNonPartitionConstraint().equals(newHandle.getNonPartitionConstraint()) &&
                tableHandle.getConstraintColumns().equals(newHandle.getConstraintColumns())) {
            return Optional.empty();
        }

        return Optional.of(new ConstraintApplicationResult<>(
                newHandle,
                newRemainingConstraint.transformKeys(ColumnHandle.class::cast),
                extractionResult.remainingExpression(),
                false));
    }

    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        DeltaLakeTableHandle deltaLakeTableHandle = (DeltaLakeTableHandle) tableHandle;

        // Create projected column representations for supported sub expressions. Simple column references and chain of
        // dereferences on a variable are supported right now.
        Set<ConnectorExpression> projectedExpressions = projections.stream()
                .flatMap(expression -> extractSupportedProjectedColumns(expression).stream())
                .collect(toImmutableSet());

        Map<ConnectorExpression, ProjectedColumnRepresentation> columnProjections = projectedExpressions.stream()
                .collect(toImmutableMap(Function.identity(), ApplyProjectionUtil::createProjectedColumnRepresentation));

        // all references are simple variables
        if (!isProjectionPushdownEnabled(session)
                || columnProjections.values().stream().allMatch(ProjectedColumnRepresentation::isVariable)) {
            Set<DeltaLakeColumnHandle> projectedColumns = assignments.values().stream()
                    .map(DeltaLakeColumnHandle.class::cast)
                    .collect(toImmutableSet());
            // Check if column was projected already in previous call
            if (deltaLakeTableHandle.getProjectedColumns().isPresent()
                    && deltaLakeTableHandle.getProjectedColumns().get().equals(projectedColumns)) {
                return Optional.empty();
            }

            List<Assignment> newColumnAssignments = assignments.entrySet().stream()
                    .map(assignment -> new Assignment(
                            assignment.getKey(),
                            assignment.getValue(),
                            ((DeltaLakeColumnHandle) assignment.getValue()).baseType()))
                    .collect(toImmutableList());

            return Optional.of(new ProjectionApplicationResult<>(
                    deltaLakeTableHandle.withProjectedColumns(projectedColumns),
                    projections,
                    newColumnAssignments,
                    false));
        }

        Map<String, Assignment> newAssignments = new HashMap<>();
        ImmutableMap.Builder<ConnectorExpression, Variable> newVariablesBuilder = ImmutableMap.builder();
        ImmutableSet.Builder<DeltaLakeColumnHandle> projectedColumnsBuilder = ImmutableSet.builder();

        for (Entry<ConnectorExpression, ProjectedColumnRepresentation> entry : columnProjections.entrySet()) {
            ConnectorExpression expression = entry.getKey();
            ProjectedColumnRepresentation projectedColumn = entry.getValue();

            DeltaLakeColumnHandle projectedColumnHandle;
            String projectedColumnName;

            // See if input already contains a columnhandle for this projected column, avoid creating duplicates.
            Optional<String> existingColumn = find(assignments, projectedColumn);

            if (existingColumn.isPresent()) {
                projectedColumnName = existingColumn.get();
                projectedColumnHandle = (DeltaLakeColumnHandle) assignments.get(projectedColumnName);
            }
            else {
                // Create a new column handle
                DeltaLakeColumnHandle oldColumnHandle = (DeltaLakeColumnHandle) assignments.get(projectedColumn.getVariable().getName());
                projectedColumnHandle = projectColumn(oldColumnHandle, projectedColumn.getDereferenceIndices(), expression.getType(), getColumnMappingMode(deltaLakeTableHandle.getMetadataEntry(), deltaLakeTableHandle.getProtocolEntry()));
                projectedColumnName = projectedColumnHandle.qualifiedPhysicalName();
            }

            Variable projectedColumnVariable = new Variable(projectedColumnName, expression.getType());
            Assignment newAssignment = new Assignment(projectedColumnName, projectedColumnHandle, expression.getType());
            newAssignments.putIfAbsent(projectedColumnName, newAssignment);

            newVariablesBuilder.put(expression, projectedColumnVariable);
            projectedColumnsBuilder.add(projectedColumnHandle);
        }

        // Modify projections to refer to new variables
        Map<ConnectorExpression, Variable> newVariables = newVariablesBuilder.buildOrThrow();
        List<ConnectorExpression> newProjections = projections.stream()
                .map(expression -> replaceWithNewVariables(expression, newVariables))
                .collect(toImmutableList());

        List<Assignment> outputAssignments = ImmutableList.copyOf(newAssignments.values());
        return Optional.of(new ProjectionApplicationResult<>(
                deltaLakeTableHandle.withProjectedColumns(projectedColumnsBuilder.build()),
                newProjections,
                outputAssignments,
                false));
    }

    private static DeltaLakeColumnHandle projectColumn(DeltaLakeColumnHandle column, List<Integer> indices, Type projectedColumnType, ColumnMappingMode columnMappingMode)
    {
        if (indices.isEmpty()) {
            return column;
        }
        Optional<DeltaLakeColumnProjectionInfo> existingProjectionInfo = column.projectionInfo();
        ImmutableList.Builder<String> dereferenceNames = ImmutableList.builder();
        ImmutableList.Builder<Integer> dereferenceIndices = ImmutableList.builder();

        if (!column.isBaseColumn()) {
            dereferenceNames.addAll(existingProjectionInfo.orElseThrow().dereferencePhysicalNames());
            dereferenceIndices.addAll(existingProjectionInfo.orElseThrow().dereferenceIndices());
        }

        Type columnType = switch (columnMappingMode) {
            case ID, NAME -> column.basePhysicalType();
            case NONE -> column.baseType();
            default -> throw new TrinoException(NOT_SUPPORTED, "Projecting columns with column mapping %s is not supported".formatted(columnMappingMode));
        };

        for (int index : dereferenceIndices.build()) {
            RowType.Field field = ((RowType) columnType).getFields().get(index);
            columnType = field.getType();
        }

        for (int index : indices) {
            RowType.Field field = ((RowType) columnType).getFields().get(index);
            dereferenceNames.add(field.getName().orElseThrow());
            columnType = field.getType();
        }
        dereferenceIndices.addAll(indices);

        DeltaLakeColumnProjectionInfo projectionInfo = new DeltaLakeColumnProjectionInfo(
                projectedColumnType,
                dereferenceIndices.build(),
                dereferenceNames.build());

        return new DeltaLakeColumnHandle(
                column.baseColumnName(),
                column.baseType(),
                column.baseFieldId(),
                column.basePhysicalColumnName(),
                column.basePhysicalType(),
                REGULAR,
                Optional.of(projectionInfo));
    }

    /**
     * Returns the assignment key corresponding to the column represented by projectedColumn in the assignments, if one exists.
     * The variable in the projectedColumn can itself be a representation of another projected column. For example,
     * say a projected column representation has variable "x" and a dereferenceIndices=[0]. "x" can in-turn map to a projected
     * column handle with base="a" and [1, 2] as dereference indices. Then the method searches for a column handle in
     * assignments with base="a" and dereferenceIndices=[1, 2, 0].
     */
    private static Optional<String> find(Map<String, ColumnHandle> assignments, ProjectedColumnRepresentation projectedColumn)
    {
        DeltaLakeColumnHandle variableColumn = (DeltaLakeColumnHandle) assignments.get(projectedColumn.getVariable().getName());

        requireNonNull(variableColumn, "variableColumn is null");

        String baseColumnName = variableColumn.baseColumnName();

        List<Integer> variableColumnIndices = variableColumn.projectionInfo()
                .map(DeltaLakeColumnProjectionInfo::dereferenceIndices)
                .orElse(ImmutableList.of());

        List<Integer> projectionIndices = ImmutableList.<Integer>builder()
                .addAll(variableColumnIndices)
                .addAll(projectedColumn.getDereferenceIndices())
                .build();

        for (Entry<String, ColumnHandle> entry : assignments.entrySet()) {
            DeltaLakeColumnHandle column = (DeltaLakeColumnHandle) entry.getValue();
            if (column.baseColumnName().equals(baseColumnName) &&
                    column.projectionInfo()
                            .map(DeltaLakeColumnProjectionInfo::dereferenceIndices)
                            .orElse(ImmutableList.of())
                            .equals(projectionIndices)) {
                return Optional.of(entry.getKey());
            }
        }

        return Optional.empty();
    }

    @Override
    public void validateScan(ConnectorSession session, ConnectorTableHandle handle)
    {
        DeltaLakeTableHandle deltaLakeTableHandle = (DeltaLakeTableHandle) handle;

        if (isQueryPartitionFilterRequired(session)) {
            List<String> partitionColumns = deltaLakeTableHandle.getMetadataEntry().getOriginalPartitionColumns();
            if (!partitionColumns.isEmpty()) {
                if (deltaLakeTableHandle.getAnalyzeHandle().isPresent()) {
                    throw new TrinoException(
                            QUERY_REJECTED,
                            "ANALYZE statement can not be performed on partitioned tables because filtering is required on at least one partition. However, the partition filtering check can be disabled with the catalog session property 'query_partition_filter_required'.");
                }
                Set<String> referencedColumns =
                        deltaLakeTableHandle.getConstraintColumns().stream()
                                .map(DeltaLakeColumnHandle::baseColumnName)
                                .collect(toImmutableSet());
                if (Collections.disjoint(referencedColumns, partitionColumns)) {
                    throw new TrinoException(
                            QUERY_REJECTED,
                            format("Filter required on %s for at least one partition column: %s", deltaLakeTableHandle.getSchemaTableName(), String.join(", ", partitionColumns)));
                }
            }
        }
    }

    @Override
    public ConnectorAnalyzeMetadata getStatisticsCollectionMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, Map<String, Object> analyzeProperties)
    {
        if (!isExtendedStatisticsEnabled(session)) {
            throw new TrinoException(NOT_SUPPORTED, format(
                    "ANALYZE not supported if extended statistics are disabled. Enable via %s config property or %s session property.",
                    DeltaLakeConfig.EXTENDED_STATISTICS_ENABLED,
                    DeltaLakeSessionProperties.EXTENDED_STATISTICS_ENABLED));
        }

        DeltaLakeTableHandle handle = checkValidTableHandle(tableHandle);
        MetadataEntry metadata = handle.getMetadataEntry();

        Optional<Instant> filesModifiedAfterFromProperties = getFilesModifiedAfterProperty(analyzeProperties);
        AnalyzeMode analyzeMode = getRefreshMode(analyzeProperties);

        Optional<ExtendedStatistics> statistics = Optional.empty();
        if (analyzeMode == INCREMENTAL) {
            statistics = statisticsAccess.readExtendedStatistics(session, handle.getSchemaTableName(), handle.getLocation(), getTableCredentials(handle.toCredentialsHandle()));
        }

        Optional<Instant> alreadyAnalyzedModifiedTimeMax = statistics.map(ExtendedStatistics::getAlreadyAnalyzedModifiedTimeMax);

        // determine list of files we want to read based on what caller requested via files_modified_after and what files were already analyzed in the past
        Optional<Instant> filesModifiedAfter = Optional.empty();
        if (filesModifiedAfterFromProperties.isPresent() || alreadyAnalyzedModifiedTimeMax.isPresent()) {
            filesModifiedAfter = Optional.of(Comparators.max(
                    filesModifiedAfterFromProperties.orElse(EPOCH),
                    alreadyAnalyzedModifiedTimeMax.orElse(EPOCH)));
        }

        List<DeltaLakeColumnMetadata> columnsMetadata = extractSchema(metadata, handle.getProtocolEntry(), typeManager);
        Set<String> analyzableColumnNames = columnsMetadata.stream()
                .filter(column -> shouldCollectExtendedStatistics(column.columnMetadata()))
                .map(column -> column.name().toLowerCase(ENGLISH))
                .collect(toImmutableSet());
        Optional<Set<String>> analyzeColumnNames = getColumnNames(analyzeProperties);
        if (analyzeColumnNames.isPresent()) {
            Set<String> columnNames = analyzeColumnNames.get();
            // validate that proper column names are passed via `columns` analyze property
            if (columnNames.isEmpty()) {
                throw new TrinoException(INVALID_ANALYZE_PROPERTY, "Cannot specify empty list of columns for analysis");
            }

            if (!analyzableColumnNames.containsAll(columnNames)) {
                throw new TrinoException(
                        INVALID_ANALYZE_PROPERTY,
                        format("Invalid columns specified for analysis: %s", Sets.difference(columnNames, analyzableColumnNames)));
            }
        }

        // verify that we do not extend set of analyzed columns
        Optional<Set<String>> oldAnalyzeColumnNames = statistics.flatMap(ExtendedStatistics::getAnalyzedColumns);
        if (oldAnalyzeColumnNames.isPresent()) {
            if (analyzeColumnNames.isEmpty() || !oldAnalyzeColumnNames.get().containsAll(analyzeColumnNames.get())) {
                throw new TrinoException(INVALID_ANALYZE_PROPERTY, format(
                        "List of columns to be analyzed must be a subset of previously used: %s. To extend list of analyzed columns drop table statistics",
                        oldAnalyzeColumnNames.get()));
            }
        }

        AnalyzeHandle analyzeHandle = new AnalyzeHandle(statistics.isEmpty() ? FULL_REFRESH : INCREMENTAL, filesModifiedAfter, analyzeColumnNames);
        DeltaLakeTableHandle newHandle = new DeltaLakeTableHandle(
                handle.getSchemaTableName().getSchemaName(),
                handle.getSchemaTableName().getTableName(),
                handle.tableType(),
                handle.getLocation(),
                metadata,
                handle.getProtocolEntry(),
                TupleDomain.all(),
                TupleDomain.all(),
                false,
                Optional.empty(),
                Optional.of(analyzeHandle),
                handle.getReadVersion(),
                handle.isTimeTravel());
        TableStatisticsMetadata statisticsMetadata = getStatisticsCollectionMetadata(
                columnsMetadata.stream().map(DeltaLakeColumnMetadata::columnMetadata).collect(toImmutableList()),
                analyzeColumnNames.orElse(analyzableColumnNames),
                statistics.isPresent(),
                false);

        return new ConnectorAnalyzeMetadata(newHandle, statisticsMetadata);
    }

    @Override
    public TableStatisticsMetadata getStatisticsCollectionMetadataForWrite(ConnectorSession session, ConnectorTableMetadata tableMetadata, boolean tableReplace)
    {
        if (!isCollectExtendedStatisticsColumnStatisticsOnWrite(session)) {
            return TableStatisticsMetadata.empty();
        }

        Set<String> allColumnNames = tableMetadata.getColumns().stream()
                .map(ColumnMetadata::getName)
                .collect(toImmutableSet());

        Optional<Set<String>> analyzeColumnNames = Optional.empty();
        String tableLocation = getLocation(tableMetadata.getProperties());
        Optional<ExtendedStatistics> existingStatistics = Optional.empty();
        if (tableLocation != null) {
            LocatedTableHandle table = getTableHandle(session, tableMetadata.getTable(), Optional.empty(), Optional.empty());
            Optional<DeltaLakeTableCredentials> tableCredentials = Optional.ofNullable(table)
                    .flatMap(locatedTableHandle -> getTableCredentials(locatedTableHandle.toCredentialsHandle()))
                    .or(() -> getTableCredentials(VendedCredentialsHandle.empty(tableLocation)));
            existingStatistics = statisticsAccess.readExtendedStatistics(session, tableMetadata.getTable(), tableLocation, tableCredentials);
            analyzeColumnNames = existingStatistics.flatMap(ExtendedStatistics::getAnalyzedColumns);
        }

        return getStatisticsCollectionMetadata(
                tableMetadata.getColumns(),
                analyzeColumnNames.orElse(allColumnNames),
                existingStatistics.isPresent(),
                true);
    }

    private TableStatisticsMetadata getStatisticsCollectionMetadata(
            List<ColumnMetadata> tableColumns,
            Set<String> analyzeColumnNames,
            boolean extendedStatisticsExists,
            boolean isCollectionOnWrite)
    {
        // Collect file statistics only when performing ANALYZE on a table without extended statistics
        boolean collectFileStatistics = !extendedStatisticsExists && !isCollectionOnWrite;

        ImmutableSet.Builder<ColumnStatisticMetadata> columnStatistics = ImmutableSet.builder();
        tableColumns.stream()
                .filter(DeltaLakeMetadata::shouldCollectExtendedStatistics)
                .filter(columnMetadata -> analyzeColumnNames.contains(columnMetadata.getName()))
                .forEach(columnMetadata -> {
                    if (!(columnMetadata.getType() instanceof FixedWidthType)) {
                        columnStatistics.add(new ColumnStatisticMetadata(columnMetadata.getName(), TOTAL_SIZE_IN_BYTES));
                    }
                    columnStatistics.add(new ColumnStatisticMetadata(columnMetadata.getName(), NUMBER_OF_DISTINCT_VALUES_SUMMARY));
                    if (collectFileStatistics) {
                        // TODO: (https://github.com/trinodb/trino/issues/17055) Collect file level stats for VARCHAR type
                        if (!columnMetadata.getType().equals(VARCHAR)
                                && !columnMetadata.getType().equals(BOOLEAN)
                                && !columnMetadata.getType().equals(VARBINARY)) {
                            columnStatistics.add(new ColumnStatisticMetadata(columnMetadata.getName(), MIN_VALUE));
                            columnStatistics.add(new ColumnStatisticMetadata(columnMetadata.getName(), MAX_VALUE));
                        }
                        columnStatistics.add(new ColumnStatisticMetadata(columnMetadata.getName(), NUMBER_OF_NON_NULL_VALUES));
                    }
                });

        if (!isCollectionOnWrite) {
            // collect max(file modification time) for sake of incremental ANALYZE
            // File modified time does not need to be collected as a statistics because it gets derived directly from files being written
            columnStatistics.add(new ColumnStatisticMetadata(FILE_MODIFIED_TIME_COLUMN_NAME, MAX_VALUE));
        }

        Set<TableStatisticType> tableStatistics = ImmutableSet.of();
        List<String> groupingColumns = ImmutableList.of();
        if (collectFileStatistics) {
            tableStatistics = ImmutableSet.of(TableStatisticType.ROW_COUNT);
            groupingColumns = ImmutableList.of(PATH_COLUMN_NAME);
        }

        return new TableStatisticsMetadata(
                columnStatistics.build(),
                tableStatistics,
                groupingColumns);
    }

    private static boolean shouldCollectExtendedStatistics(ColumnMetadata columnMetadata)
    {
        if (columnMetadata.isHidden()) {
            return false;
        }
        Type type = columnMetadata.getType();
        // VARIANT does not support NDV statistics
        return !isStructural(type) && !type.equals(VARIANT);
    }

    @Override
    public ConnectorTableHandle beginStatisticsCollection(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        // nothing to be done here
        return tableHandle;
    }

    @Override
    public void finishStatisticsCollection(ConnectorSession session, ConnectorTableHandle table, Collection<ComputedStatistics> computedStatistics)
    {
        DeltaLakeTableHandle tableHandle = (DeltaLakeTableHandle) table;
        AnalyzeHandle analyzeHandle = tableHandle.getAnalyzeHandle().orElseThrow(() -> new IllegalArgumentException("analyzeHandle not set"));
        if (analyzeHandle.analyzeMode() == FULL_REFRESH) {
            // TODO: Populate stats for incremental ANALYZE https://github.com/trinodb/trino/issues/18110
            generateMissingFileStatistics(session, tableHandle, computedStatistics);
        }
        Optional<Instant> maxFileModificationTime = getMaxFileModificationTime(computedStatistics);
        Map<String, String> physicalColumnNameMapping = extractSchema(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry(), typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::name, DeltaLakeColumnMetadata::physicalName));
        updateTableStatistics(
                session,
                Optional.of(analyzeHandle),
                tableHandle.getSchemaTableName(),
                tableHandle.getLocation(),
                getTableCredentials(tableHandle.toCredentialsHandle()),
                maxFileModificationTime,
                computedStatistics,
                getExactColumnNames(tableHandle.getMetadataEntry()),
                Optional.of(physicalColumnNameMapping),
                false);
    }

    private void generateMissingFileStatistics(ConnectorSession session, DeltaLakeTableHandle tableHandle, Collection<ComputedStatistics> computedStatistics)
    {
        // Checkpoints have no min and max when no column supports them
        boolean hasMinMaxColumns = !columnsWithStats(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry(), typeManager).isEmpty();
        Map<String, AddFileEntry> addFileEntriesWithNoStats;
        try (Stream<AddFileEntry> activeFiles = transactionLogAccess.getActiveFiles(
                session,
                tableHandle,
                getTableCredentials(tableHandle.toCredentialsHandle()),
                getSnapshot(session, tableHandle),
                TupleDomain.all(),
                alwaysTrue())) {
            addFileEntriesWithNoStats = activeFiles
                    // Skip files with deletion vectors. Statistics computed here cover visible rows only,
                    // while numRecords must stay physical.
                    .filter(addFileEntry -> addFileEntry.getDeletionVector().isEmpty())
                    .filter(addFileEntry -> addFileEntry.getStats().isEmpty()
                            || addFileEntry.getStats().get().getNumRecords().isEmpty()
                            || (hasMinMaxColumns && (addFileEntry.getStats().get().getMaxValues().isEmpty() || addFileEntry.getStats().get().getMinValues().isEmpty()))
                            || addFileEntry.getStats().get().getNullCount().isEmpty())
                    .filter(addFileEntry -> !URI.create(addFileEntry.getPath()).isAbsolute()) // TODO: Support absolute paths https://github.com/trinodb/trino/issues/18277
                    // Statistics returns whole path to file build in DeltaLakeSplitManager, so we need to create corresponding map key for AddFileEntry.
                    .collect(toImmutableMap(addFileEntry -> buildSplitPath(Location.of(tableHandle.getLocation()), addFileEntry).toString(), identity()));
        }
        if (addFileEntriesWithNoStats.isEmpty()) {
            return;
        }

        Map</* lowercase */ String, DeltaLakeColumnHandle> lowercaseToColumnsHandles = getColumns(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry()).stream()
                .filter(column -> column.columnType() == REGULAR)
                .collect(toImmutableMap(columnHandle -> columnHandle.baseColumnName().toLowerCase(ENGLISH), identity()));

        List<AddFileEntry> updatedAddFileEntries = computedStatistics.stream()
                .map(statistics -> {
                    // Grouping by `PATH_COLUMN_NAME`.
                    String filePathFromStatistics = VARCHAR.getSlice(getOnlyElement(statistics.getGroupingValues()), 0).toStringUtf8();
                    // Check if collected statistics are for files without stats.
                    // If AddFileEntry is present in addFileEntriesWithNoStats means that it does not have statistics so prepare updated entry.
                    // If null is returned from addFileEntriesWithNoStats means that statistics are present, and we don't need to do anything.
                    AddFileEntry addFileEntry = addFileEntriesWithNoStats.get(filePathFromStatistics);
                    if (addFileEntry != null) {
                        return Optional.of(prepareUpdatedAddFileEntry(statistics, addFileEntry, lowercaseToColumnsHandles));
                    }
                    return Optional.<AddFileEntry>empty();
                })
                .flatMap(Optional::stream)
                .collect(toImmutableList());

        if (updatedAddFileEntries.isEmpty()) {
            return;
        }

        // Backfilling statistics commits to the transaction log, so the table must be writable by Trino
        checkWriteAllowed(session, tableHandle);
        checkWriteSupported(tableHandle);

        try {
            long createdTime = Instant.now().toEpochMilli();
            long readVersion = tableHandle.getReadVersion();
            long commitVersion = readVersion + 1;
            TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, tableHandle, getTableCredentials(tableHandle.toCredentialsHandle()));
            transactionLogWriter.appendCommitInfoEntry(getCommitInfoEntry(session, IsolationLevel.WRITESERIALIZABLE, commitVersion, createdTime, OPTIMIZE_OPERATION, readVersion, true));
            updatedAddFileEntries.forEach(transactionLogWriter::appendAddFileEntry);
            transactionLogWriter.flush();
        }
        catch (Throwable e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Unable to access file system for: " + tableHandle.getLocation(), e);
        }
    }

    private AddFileEntry prepareUpdatedAddFileEntry(ComputedStatistics stats, AddFileEntry addFileEntry, Map</* lowercase */ String, DeltaLakeColumnHandle> lowercaseToColumnsHandles)
    {
        DeltaLakeJsonFileStatistics deltaLakeJsonFileStatistics = DeltaLakeComputedStatistics.toDeltaLakeJsonFileStatistics(stats, lowercaseToColumnsHandles);
        try {
            return new AddFileEntry(
                    addFileEntry.getPath(),
                    addFileEntry.getPartitionValues(), // preserve original case without canonicalization
                    addFileEntry.getSize(),
                    addFileEntry.getModificationTime(),
                    false,
                    Optional.of(serializeStatsAsJson(deltaLakeJsonFileStatistics)),
                    Optional.empty(),
                    addFileEntry.getTags(),
                    addFileEntry.getDeletionVector());
        }
        catch (JacksonException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Statistics serialization error", e);
        }
    }

    private void updateTableStatistics(
            ConnectorSession session,
            Optional<AnalyzeHandle> analyzeHandle,
            SchemaTableName schemaTableName,
            String location,
            Optional<DeltaLakeTableCredentials> tableCredentials,
            Optional<Instant> maxFileModificationTime,
            Collection<ComputedStatistics> computedStatistics,
            List<String> originalColumnNames,
            Optional<Map<String, String>> physicalColumnNameMapping,
            boolean ignoreFailure)
    {
        Optional<ExtendedStatistics> oldStatistics = Optional.empty();
        boolean loadExistingStats = analyzeHandle.isEmpty() || analyzeHandle.get().analyzeMode() == INCREMENTAL;
        if (loadExistingStats) {
            oldStatistics = statisticsAccess.readExtendedStatistics(session, schemaTableName, location, tableCredentials);
        }

        // more elaborate logic for handling statistics model evaluation may need to be introduced in the future
        // for now let's have a simple check rejecting update
        oldStatistics.ifPresent(statistics ->
                checkArgument(
                        statistics.getModelVersion() == ExtendedStatistics.CURRENT_MODEL_VERSION,
                        "Existing table statistics are incompatible, run the drop statistics procedure on this table before re-analyzing"));

        Map<String, String> lowerCaseToExactColumnNames = originalColumnNames.stream()
                .collect(toImmutableMap(name -> name.toLowerCase(ENGLISH), identity()));

        Map<String, DeltaLakeColumnStatistics> oldColumnStatistics = oldStatistics.map(ExtendedStatistics::getColumnStatistics)
                .orElseGet(ImmutableMap::of);
        Map<String, DeltaLakeColumnStatistics> newColumnStatistics = toDeltaLakeColumnStatistics(computedStatistics);

        Map<String, DeltaLakeColumnStatistics> mergedColumnStatistics = newColumnStatistics.entrySet().stream()
                .map(entry -> {
                    String columnName = entry.getKey();
                    String physicalColumnName = toPhysicalColumnName(columnName, lowerCaseToExactColumnNames, physicalColumnNameMapping);
                    return Map.entry(physicalColumnName, entry.getValue());
                })
                .collect(toImmutableMap(
                        Entry::getKey,
                        entry -> {
                            String columnName = entry.getKey();
                            DeltaLakeColumnStatistics newStats = entry.getValue();
                            DeltaLakeColumnStatistics oldStats = oldColumnStatistics.get(columnName);
                            return oldStats == null
                                    ? newStats
                                    : oldStats.update(newStats);
                        }));

        // We do not want to hinder our future calls to ANALYZE if one of the files we analyzed have modification time far in the future.
        // Therefore we cap the value we store in extended_stats.json to current_time as observed on Trino coordinator.
        Instant finalAlreadyAnalyzedModifiedTimeMax = Instant.now();
        if (maxFileModificationTime.isPresent()) {
            finalAlreadyAnalyzedModifiedTimeMax = Comparators.min(maxFileModificationTime.get(), finalAlreadyAnalyzedModifiedTimeMax);
        }
        // also ensure that we are not traveling back in time
        if (oldStatistics.isPresent()) {
            finalAlreadyAnalyzedModifiedTimeMax = Comparators.max(oldStatistics.get().getAlreadyAnalyzedModifiedTimeMax(), finalAlreadyAnalyzedModifiedTimeMax);
        }

        Optional<Set<String>> analyzedColumns = analyzeHandle.flatMap(AnalyzeHandle::columns);
        // If update is invoked by other command than ANALYZE, statistics should preserve previous columns set.
        if (analyzeHandle.isEmpty()) {
            analyzedColumns = oldStatistics.flatMap(ExtendedStatistics::getAnalyzedColumns);
        }

        analyzedColumns.ifPresent(analyzeColumns -> {
            Set<String> analyzePhysicalColumns = analyzeColumns.stream()
                    .map(columnName -> toPhysicalColumnName(columnName, lowerCaseToExactColumnNames, physicalColumnNameMapping))
                    .collect(toImmutableSet());
            if (!mergedColumnStatistics.keySet().equals(analyzePhysicalColumns)) {
                // sanity validation
                throw new IllegalStateException(format("Unexpected columns in mergedColumnStatistics %s; expected %s", mergedColumnStatistics.keySet(), analyzePhysicalColumns));
            }
        });

        ExtendedStatistics mergedExtendedStatistics = new ExtendedStatistics(
                finalAlreadyAnalyzedModifiedTimeMax,
                mergedColumnStatistics,
                analyzedColumns);

        try {
            statisticsAccess.updateExtendedStatistics(session, schemaTableName, location, tableCredentials, mergedExtendedStatistics);
        }
        catch (Exception e) {
            if (ignoreFailure) {
                // We can't fail here as transaction was already committed
                LOG.error(e, "Failed to write extended statistics for the table %s", schemaTableName);
            }
            else {
                throw e;
            }
        }
    }

    private static String toPhysicalColumnName(String columnName, Map</* lowercase*/ String, String> lowerCaseToExactColumnNames, Optional<Map<String, String>> physicalColumnNameMapping)
    {
        String originalColumnName = lowerCaseToExactColumnNames.get(columnName.toLowerCase(ENGLISH));
        checkArgument(originalColumnName != null, "%s doesn't contain '%s'", lowerCaseToExactColumnNames.keySet(), columnName);
        if (physicalColumnNameMapping.isPresent()) {
            String physicalColumnName = physicalColumnNameMapping.get().get(originalColumnName);
            return requireNonNull(physicalColumnName, () -> "%s doesn't exist in %s".formatted(columnName, physicalColumnNameMapping));
        }
        return originalColumnName;
    }

    @Override
    public Optional<SystemTable> getSystemTable(ConnectorSession session, SchemaTableName tableName)
    {
        return getRawSystemTable(session, tableName).map(systemTable -> new ClassLoaderSafeSystemTable(systemTable, getClass().getClassLoader()));
    }

    private Optional<SystemTable> getRawSystemTable(ConnectorSession session, SchemaTableName systemTableName)
    {
        Optional<DeltaLakeTableType> tableType = DeltaLakeTableName.tableTypeFrom(systemTableName.getTableName());
        if (tableType.isEmpty() || tableType.get() == DeltaLakeTableType.DATA) {
            return Optional.empty();
        }

        String tableName = DeltaLakeTableName.tableNameFrom(systemTableName.getTableName());
        Optional<DeltaMetastoreTable> tableOptional;
        try {
            tableOptional = metastore.getTable(systemTableName.getSchemaName(), tableName);
        }
        catch (NotADeltaLakeTableException e) {
            return Optional.empty();
        }
        if (tableOptional.isEmpty()) {
            return Optional.empty();
        }
        DeltaMetastoreTable table = tableOptional.get();
        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(table);
        return switch (tableType.get()) {
            case DATA -> throw new VerifyException("Unexpected DATA table type"); // Handled above.
            case HISTORY -> Optional.of(new DeltaLakeHistoryTable(table, fileSystemFactory, transactionLogAccess, typeManager, tableCredentials));
            case TRANSACTIONS -> Optional.of(new DeltaLakeTransactionsTable(table, fileSystemFactory, transactionLogAccess, typeManager, tableCredentials));
            case PROPERTIES -> Optional.of(new DeltaLakePropertiesTable(fileSystemFactory, table, transactionLogAccess, tableCredentials));
            case PARTITIONS -> Optional.of(new DeltaLakePartitionsTable(session, fileSystemFactory, table, transactionLogAccess, typeManager, tableCredentials));
        };
    }

    @Override
    public boolean allowSplittingReadIntoMultipleSubQueries(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        // delta lake supports only a columnar (parquet) storage format
        return true;
    }

    @Override
    public WriterScalingOptions getNewTableWriterScalingOptions(ConnectorSession session, SchemaTableName tableName, Map<String, Object> tableProperties)
    {
        return WriterScalingOptions.ENABLED;
    }

    @Override
    public WriterScalingOptions getInsertWriterScalingOptions(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return WriterScalingOptions.ENABLED;
    }

    @Override
    public void truncateTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        executeDelete(session, checkValidTableHandle(tableHandle), TRUNCATE_OPERATION);
    }

    @Override
    public Optional<ConnectorTableHandle> applyDelete(ConnectorSession session, ConnectorTableHandle handle)
    {
        DeltaLakeTableHandle tableHandle = (DeltaLakeTableHandle) handle;
        if (changeDataFeedEnabled(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry()).orElse(false)) {
            // For tables with CDF enabled the DELETE operation can't be performed only on metadata files
            return Optional.empty();
        }

        return Optional.of(tableHandle);
    }

    @Override
    public OptionalLong executeDelete(ConnectorSession session, ConnectorTableHandle handle)
    {
        return executeDelete(session, handle, DELETE_OPERATION);
    }

    private OptionalLong executeDelete(ConnectorSession session, ConnectorTableHandle handle, String operation)
    {
        DeltaLakeTableHandle tableHandle = (DeltaLakeTableHandle) handle;
        if (isAppendOnly(tableHandle.getMetadataEntry(), tableHandle.getProtocolEntry())) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot modify rows from a table with '" + APPEND_ONLY_CONFIGURATION_KEY + "' set to true");
        }
        checkWriteAllowed(session, tableHandle);
        checkWriteSupported(tableHandle);
        if (tableHandle.getEnforcedPartitionConstraint().isNone() || tableHandle.getNonPartitionConstraint().isNone()) {
            // No file can match, and the file column domains of a none constraint would match every file
            return OptionalLong.of(0);
        }

        AtomicReference<CommitDeleteOperationResult> attemptedCommit = new AtomicReference<>();
        CommitDeleteOperationResult commitDeleteOperationResult;
        try {
            IsolationLevel isolationLevel = getIsolationLevel(tableHandle.getMetadataEntry());
            AtomicReference<Long> readVersion = new AtomicReference<>(tableHandle.getReadVersion());
            commitDeleteOperationResult = Failsafe.with(TRANSACTION_CONFLICT_RETRY_POLICY)
                    .get(context -> commitDeleteOperation(session, tableHandle, operation, isolationLevel, readVersion, attemptedCommit, context.getAttemptCount()));
        }
        catch (Exception e) {
            Optional<Long> attemptedVersion = Optional.ofNullable(attemptedCommit.get()).map(CommitDeleteOperationResult::commitVersion);
            // Returns only when the landed entry is this query's commit, which is the attempt recorded in attemptedCommit
            recoverOwnCommit(session, tableHandle.location(), getTableCredentials(tableHandle.toCredentialsHandle()), attemptedVersion, ImmutableList.of(), e);
            commitDeleteOperationResult = attemptedCommit.get();
        }
        try {
            writeCheckpointIfNeeded(
                    session,
                    tableHandle.getSchemaTableName(),
                    tableHandle.location(),
                    getTableCredentials(tableHandle.toCredentialsHandle()),
                    tableHandle.getReadVersion(),
                    tableHandle.getMetadataEntry().getCheckpointInterval(),
                    commitDeleteOperationResult.commitVersion(),
                    Optional.empty(),
                    Optional.empty());
            enqueueUpdateInfo(
                    session,
                    tableHandle.getSchemaName(),
                    tableHandle.getTableName(),
                    commitDeleteOperationResult.commitVersion,
                    tableHandle.getMetadataEntry().getSchemaString(),
                    Optional.ofNullable(tableHandle.getMetadataEntry().getDescription()));
            return commitDeleteOperationResult.deletedRecords();
        }
        catch (Exception e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Failed to write Delta Lake transaction log entry", e);
        }
    }

    private CommitDeleteOperationResult commitDeleteOperation(
            ConnectorSession session,
            DeltaLakeTableHandle tableHandle,
            String operation,
            IsolationLevel isolationLevel,
            AtomicReference<Long> readVersion,
            AtomicReference<CommitDeleteOperationResult> attemptedCommit,
            int attemptCount)
            throws IOException
    {
        String tableLocation = tableHandle.location();

        Optional<DeltaLakeTableCredentials> tableCredentials = getTableCredentials(tableHandle.toCredentialsHandle());
        TransactionLogWriter transactionLogWriter = transactionLogWriterFactory.createWriter(session, tableHandle, tableCredentials);

        long writeTimestamp = Instant.now().toEpochMilli();
        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
        long currentVersion = getMandatoryCurrentVersion(fileSystem, tableLocation, readVersion.get());
        Optional<Long> attemptedVersion = Optional.ofNullable(attemptedCommit.get()).map(CommitDeleteOperationResult::commitVersion);
        if (checkForConcurrentTransactionConflicts(session, fileSystem, ImmutableList.of(tableHandle.getEnforcedPartitionConstraint()), isolationLevel, currentVersion, readVersion, attemptedVersion, tableHandle.getLocation(), attemptCount)) {
            return attemptedCommit.get();
        }
        long commitVersion = currentVersion + 1;
        transactionLogWriter.appendCommitInfoEntry(getCommitInfoEntry(session, isolationLevel, commitVersion, writeTimestamp, operation, tableHandle.getReadVersion(), false));

        Domain pathDomain = getPathDomain(tableHandle.getNonPartitionConstraint());
        Domain fileModifiedDomain = getFileModifiedTimeDomain(tableHandle.getNonPartitionConstraint());
        Domain fileSizeDomain = getFileSizeDomain(tableHandle.getNonPartitionConstraint());

        long deletedRecords = 0L;
        boolean allDeletedFilesStatsPresent = true;
        try (Stream<AddFileEntry> activeFiles = getAddFileEntriesMatchingEnforcedPartitionConstraint(session, tableHandle)) {
            Iterator<AddFileEntry> addFileEntryIterator = activeFiles.iterator();
            while (addFileEntryIterator.hasNext()) {
                AddFileEntry addFileEntry = addFileEntryIterator.next();

                String splitPath = buildSplitPath(Location.of(tableHandle.getLocation()), addFileEntry).toString();
                if (!pathMatchesPredicate(pathDomain, splitPath)) {
                    continue;
                }

                if (!fileModifiedTimeMatchesPredicate(fileModifiedDomain, addFileEntry.getModificationTime())) {
                    continue;
                }

                if (!fileSizeMatchesPredicate(fileSizeDomain, addFileEntry.getSize())) {
                    continue;
                }

                transactionLogWriter.appendRemoveFileEntry(new RemoveFileEntry(addFileEntry.getPath(), addFileEntry.getPartitionValues(), writeTimestamp, true, addFileEntry.getDeletionVector()));

                // Statistics from older ANALYZE versions may already exclude deleted rows and lack tightBounds.
                // Require tightBounds=false for files with deletion vectors before subtracting their cardinality.
                Optional<Long> fileRecords = addFileEntry.getStats()
                        .filter(statistics -> addFileEntry.getDeletionVector().isEmpty()
                                || statistics.getTightBounds().filter(tightBounds -> !tightBounds).isPresent())
                        .flatMap(DeltaLakeFileStatistics::getNumRecords)
                        .map(records -> records - addFileEntry.getDeletionVector().map(DeletionVectorEntry::cardinality).orElse(0L));
                allDeletedFilesStatsPresent &= fileRecords.isPresent();
                deletedRecords += fileRecords.orElse(0L);
            }
        }

        attemptedCommit.set(new CommitDeleteOperationResult(commitVersion, allDeletedFilesStatsPresent ? OptionalLong.of(deletedRecords) : OptionalLong.empty()));
        transactionLogWriter.flush();
        return attemptedCommit.get();
    }

    private record CommitDeleteOperationResult(long commitVersion, OptionalLong deletedRecords)
    {
        CommitDeleteOperationResult
        {
            requireNonNull(deletedRecords, "deletedRecords is null");
        }
    }

    private void enqueueUpdateInfo(ConnectorSession session, String schemaName, String tableName, long version, String schemaString, Optional<String> tableComment)
    {
        if (!metadataScheduler.canStoreTableMetadata(session, schemaString, tableComment)) {
            return;
        }
        tableUpdateInfos.put(new SchemaTableName(schemaName, tableName), new TableUpdateInfo(session, version, schemaString, tableComment));
    }

    public void commit()
    {
        metadataScheduler.putAll(tableUpdateInfos);
        tableUpdateInfos.clear();
    }

    private Stream<AddFileEntry> getAddFileEntriesMatchingEnforcedPartitionConstraint(ConnectorSession session, DeltaLakeTableHandle tableHandle)
    {
        TableSnapshot tableSnapshot = getSnapshot(session, tableHandle);
        Stream<AddFileEntry> validDataFiles = transactionLogAccess.getActiveFiles(session, tableHandle, getTableCredentials(tableHandle.toCredentialsHandle()), tableSnapshot);
        TupleDomain<DeltaLakeColumnHandle> enforcedPartitionConstraint = tableHandle.getEnforcedPartitionConstraint();
        if (enforcedPartitionConstraint.isAll()) {
            return validDataFiles;
        }
        Map<DeltaLakeColumnHandle, Domain> enforcedDomains = enforcedPartitionConstraint.getDomains().orElseThrow();
        return validDataFiles
                .filter(addAction -> partitionMatchesPredicate(addAction.getCanonicalPartitionValues(), enforcedDomains));
    }

    private static Map<String, DeltaLakeColumnStatistics> toDeltaLakeColumnStatistics(Collection<ComputedStatistics> computedStatistics)
    {
        return computedStatistics.stream()
                .map(statistics -> createColumnToComputedStatisticsMap(statistics.getColumnStatistics()).entrySet().stream()
                        .collect(toImmutableMap(Entry::getKey, entry -> createDeltaLakeColumnStatistics(entry.getValue()))))
                .map(Map::entrySet)
                .flatMap(Collection::stream)
                .collect(toImmutableMap(Entry::getKey, Entry::getValue, DeltaLakeColumnStatistics::update));
    }

    private static Map<String, Map<ColumnStatisticType, Block>> createColumnToComputedStatisticsMap(Map<ColumnStatisticMetadata, Block> computedStatistics)
    {
        ImmutableTable.Builder<String, ColumnStatisticType, Block> result = ImmutableTable.builder();
        computedStatistics.forEach((metadata, block) -> {
            if (metadata.getColumnName().equals(FILE_MODIFIED_TIME_COLUMN_NAME)) {
                return;
            }
            if (!SUPPORTED_STATISTICS_TYPE.contains(metadata.getStatisticType())) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected statistics collection: " + metadata);
            }

            result.put(metadata.getColumnName(), metadata.getStatisticType(), block);
        });
        return result.buildOrThrow().rowMap();
    }

    private static DeltaLakeColumnStatistics createDeltaLakeColumnStatistics(Map<ColumnStatisticType, Block> computedStatistics)
    {
        OptionalLong totalSize = OptionalLong.empty();
        if (computedStatistics.containsKey(TOTAL_SIZE_IN_BYTES)) {
            totalSize = getLongValue(computedStatistics.get(TOTAL_SIZE_IN_BYTES));
        }
        HyperLogLog ndvSummary = getHyperLogLogForNdv(computedStatistics.get(NUMBER_OF_DISTINCT_VALUES_SUMMARY));
        return DeltaLakeColumnStatistics.create(totalSize, ndvSummary);
    }

    private static OptionalLong getLongValue(Block block)
    {
        if (block.isNull(0)) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(BIGINT.getLong(block, 0));
    }

    private static HyperLogLog getHyperLogLogForNdv(Block block)
    {
        if (block.isNull(0)) {
            return HyperLogLog.newInstance(4096); // number of buckets used by $approx_set
        }
        Slice serializedSummary = (Slice) blockToNativeValue(HyperLogLogType.HYPER_LOG_LOG, block);
        return HyperLogLog.newInstance(serializedSummary);
    }

    private static Optional<Instant> getMaxFileModificationTime(Collection<ComputedStatistics> computedStatistics)
    {
        return computedStatistics.stream()
                .map(ComputedStatistics::getColumnStatistics)
                .map(Map::entrySet)
                .flatMap(Collection::stream)
                .filter(entry -> entry.getKey().getColumnName().equals(FILE_MODIFIED_TIME_COLUMN_NAME))
                .flatMap(entry -> {
                    ColumnStatisticMetadata columnStatisticMetadata = entry.getKey();
                    if (columnStatisticMetadata.getStatisticType() != MAX_VALUE) {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected statistics collection: " + columnStatisticMetadata);
                    }
                    if (entry.getValue().isNull(0)) {
                        return Stream.of();
                    }
                    return Stream.of(Instant.ofEpochMilli(unpackMillisUtc(TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS.getLong(entry.getValue(), 0))));
                })
                .max(naturalOrder());
    }

    public DeltaLakeMetastore getMetastore()
    {
        return metastore;
    }

    private static ColumnMetadata getColumnMetadata(DeltaLakeColumnHandle column, Optional<String> comment, boolean nullability, Optional<String> generationExpression)
    {
        String columnName;
        Type columnType;
        if (column.isBaseColumn()) {
            columnName = column.baseColumnName();
            columnType = column.baseType();
        }
        else {
            DeltaLakeColumnProjectionInfo projectionInfo = column.projectionInfo().orElseThrow();
            columnName = column.qualifiedPhysicalName();
            columnType = projectionInfo.type();
        }
        return ColumnMetadata.builder()
                .setName(columnName)
                .setType(columnType)
                .setTimeZone(containsTimestampWithTimeZone(columnType) ? Optional.of(UTC_KEY) : Optional.empty())
                .setHidden(column.columnType() == SYNTHESIZED)
                .setComment(comment)
                .setNullable(nullability)
                .setExtraInfo(generationExpression.map(expression -> "generated: " + expression))
                .build();
    }

    public static DeltaLakeTableHandle checkValidTableHandle(ConnectorTableHandle tableHandle)
    {
        requireNonNull(tableHandle, "tableHandle is null");
        if (tableHandle instanceof CorruptedDeltaLakeTableHandle corruptedTableHandle) {
            throw corruptedTableHandle.createException();
        }
        return ((DeltaLakeTableHandle) tableHandle);
    }

    public static TupleDomain<DeltaLakeColumnHandle> createStatisticsPredicate(
            AddFileEntry addFileEntry,
            List<DeltaLakeColumnMetadata> schema,
            List<String> canonicalPartitionColumns)
    {
        return addFileEntry.getStats()
                .map(deltaLakeFileStatistics -> withColumnDomains(
                        schema.stream()
                                .filter(column -> canUseInPredicate(column.columnMetadata()))
                                .collect(toImmutableMap(
                                        column -> DeltaLakeMetadata.toColumnHandle(column.name(), column.type(), column.fieldId(), column.physicalName(), column.physicalColumnType(), canonicalPartitionColumns),
                                        column -> buildColumnDomain(column, deltaLakeFileStatistics, canonicalPartitionColumns)))))
                .orElseGet(TupleDomain::all);
    }

    private static boolean canUseInPredicate(ColumnMetadata column)
    {
        Type type = column.getType();
        return type.equals(TINYINT)
                || type.equals(SMALLINT)
                || type.equals(INTEGER)
                || type.equals(BIGINT)
                || type.equals(REAL)
                || type.equals(DOUBLE)
                || type.equals(BOOLEAN)
                || type.equals(DATE)
                || type instanceof TimestampWithTimeZoneType
                || type instanceof DecimalType
                || type.equals(VARCHAR);
    }

    private static Domain buildColumnDomain(DeltaLakeColumnMetadata column, DeltaLakeFileStatistics stats, List<String> canonicalPartitionColumns)
    {
        Optional<Long> nullCount = stats.getNullCount(column.physicalName());
        if (nullCount.isEmpty()) {
            // No stats were collected for this column; this can happen in 2 scenarios:
            // 1. The column didn't exist in the schema when the data file was created
            // 2. The column does exist in the file, but Spark property 'delta.dataSkippingNumIndexedCols'
            //    was used to limit the number of columns for which stats are collected
            // Since we don't know which scenario we're dealing with, we can't make a decision to prune.
            return Domain.all(column.type());
        }
        if (stats.getNumRecords().equals(nullCount)) {
            return Domain.onlyNull(column.type());
        }

        boolean hasNulls = nullCount.get() > 0;
        DeltaLakeColumnHandle deltaLakeColumnHandle = toColumnHandle(column.name(), column.type(), column.fieldId(), column.physicalName(), column.physicalColumnType(), canonicalPartitionColumns);
        Optional<Object> minValue = stats.getMinColumnValue(deltaLakeColumnHandle);
        if (minValue.isPresent() && isFloatingPointNaN(column.type(), minValue.get())) {
            return allValues(column.type(), hasNulls);
        }
        if (isNotFinite(minValue, column.type())) {
            minValue = Optional.empty();
        }
        Optional<Object> maxValue = stats.getMaxColumnValue(deltaLakeColumnHandle);
        if (maxValue.isPresent() && isFloatingPointNaN(column.type(), maxValue.get())) {
            return allValues(column.type(), hasNulls);
        }
        if (isNotFinite(maxValue, column.type())) {
            maxValue = Optional.empty();
        }
        maxValue = maxValue.map(value -> widenTruncatedTimestampMaximum(column.type(), value));
        if (minValue.isPresent() && maxValue.isPresent()) {
            return Domain.create(
                    ofRanges(range(column.type(), minValue.get(), true, maxValue.get(), true)),
                    hasNulls);
        }
        if (minValue.isPresent()) {
            return Domain.create(ofRanges(greaterThanOrEqual(column.type(), minValue.get())), hasNulls);
        }

        return maxValue
                .map(value -> Domain.create(ofRanges(lessThanOrEqual(column.type(), value)), hasNulls))
                .orElseGet(() -> Domain.all(column.type()));
    }

    private static Object widenTruncatedTimestampMaximum(Type type, Object value)
    {
        if (type instanceof TimestampWithTimeZoneType timestampWithTimeZoneType && timestampWithTimeZoneType.getPrecision() > TIMESTAMP_TZ_MILLIS.getPrecision()) {
            // other engines truncate the maximum down to milliseconds, so a file holding only 01:02:03.456789 records 01:02:03.456,
            // and a filter above the recorded maximum would otherwise prune the file
            LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) value;
            return LongTimestampWithTimeZone.fromEpochMillisAndFraction(timestamp.getEpochMillis() + 1, timestamp.getPicosOfMilli(), timestamp.getTimeZoneKey());
        }
        return value;
    }

    private static boolean isNotFinite(Optional<Object> value, Type type)
    {
        if (value.isEmpty()) {
            return false;
        }
        Object object = value.get();
        if (type == DOUBLE) {
            return !Double.isFinite((double) object);
        }
        if (type == REAL) {
            return !Float.isFinite(Float.intBitsToFloat(toIntExact((long) object)));
        }
        if (type == NUMBER) {
            return switch (((TrinoNumber) object).toBigDecimal()) {
                case TrinoNumber.NotANumber _, TrinoNumber.Infinity _ -> true;
                case TrinoNumber.BigDecimalValue _ -> false;
            };
        }
        return false;
    }

    private static Domain allValues(Type type, boolean includeNull)
    {
        if (includeNull) {
            return Domain.all(type);
        }
        return Domain.notNull(type);
    }

    private static DeltaLakeColumnHandle toColumnHandle(String originalName, Type type, OptionalInt fieldId, String physicalName, Type physicalType, Collection<String> partitionColumns)
    {
        boolean isPartitionKey = partitionColumns.stream().anyMatch(partition -> partition.equalsIgnoreCase(originalName));
        return new DeltaLakeColumnHandle(
                originalName,
                type,
                fieldId,
                physicalName,
                physicalType,
                isPartitionKey ? PARTITION_KEY : REGULAR,
                Optional.empty());
    }

    private static Optional<String> getQueryId(Database database)
    {
        return Optional.ofNullable(database.getParameters().get(TRINO_QUERY_ID_NAME));
    }
}
