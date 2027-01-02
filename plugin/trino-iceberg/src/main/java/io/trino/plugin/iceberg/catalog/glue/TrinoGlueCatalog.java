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
package io.trino.plugin.iceberg.catalog.glue;

import com.google.common.cache.Cache;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.UncheckedExecutionException;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import io.airlift.log.Logger;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.SchemaAlreadyExistsException;
import io.trino.metastore.TableInfo;
import io.trino.plugin.hive.TrinoViewUtil;
import io.trino.plugin.hive.ViewAlreadyExistsException;
import io.trino.plugin.hive.ViewReaderUtil;
import io.trino.plugin.iceberg.IcebergMaterializedViewDefinition;
import io.trino.plugin.iceberg.IcebergMetadata;
import io.trino.plugin.iceberg.UnknownTableTypeException;
import io.trino.plugin.iceberg.catalog.AbstractTrinoCatalog;
import io.trino.plugin.iceberg.catalog.IcebergTableOperations;
import io.trino.plugin.iceberg.catalog.IcebergTableOperationsProvider;
import io.trino.plugin.iceberg.fileio.ForwardingFileIoFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.MaterializedViewNotFoundException;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.FileIO;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.glue.model.AccessDeniedException;
import software.amazon.awssdk.services.glue.model.AlreadyExistsException;
import software.amazon.awssdk.services.glue.model.Column;
import software.amazon.awssdk.services.glue.model.Database;
import software.amazon.awssdk.services.glue.model.DatabaseInput;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.Table;
import software.amazon.awssdk.services.glue.model.TableInput;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Streams.stream;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.filesystem.Locations.appendPath;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.plugin.base.util.ExecutorUtil.processWithAdditionalThreads;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_DATABASE_LOCATION_ERROR;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_METASTORE_ERROR;
import static io.trino.plugin.hive.HiveMetadata.STORAGE_TABLE;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.TrinoViewUtil.createViewProperties;
import static io.trino.plugin.hive.ViewReaderUtil.encodeViewData;
import static io.trino.plugin.hive.ViewReaderUtil.isTrinoMaterializedView;
import static io.trino.plugin.hive.ViewReaderUtil.isTrinoView;
import static io.trino.plugin.hive.metastore.glue.GlueConverter.getTableType;
import static io.trino.plugin.hive.metastore.glue.GlueConverter.getTableTypeNullable;
import static io.trino.plugin.hive.util.HiveUtil.isHiveSystemSchema;
import static io.trino.plugin.hive.util.HiveUtil.isIcebergTable;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_BAD_DATA;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_CATALOG_ERROR;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergExceptions.isNotFoundException;
import static io.trino.plugin.iceberg.IcebergExceptions.translateMetadataException;
import static io.trino.plugin.iceberg.IcebergMaterializedViewDefinition.decodeMaterializedViewData;
import static io.trino.plugin.iceberg.IcebergMaterializedViewDefinition.encodeMaterializedViewData;
import static io.trino.plugin.iceberg.IcebergMaterializedViewDefinition.fromConnectorMaterializedViewDefinition;
import static io.trino.plugin.iceberg.IcebergMaterializedViewProperties.STORAGE_SCHEMA;
import static io.trino.plugin.iceberg.IcebergSchemaProperties.LOCATION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isUseFileSizeFromMetadata;
import static io.trino.plugin.iceberg.IcebergTableName.isMaterializedViewStorage;
import static io.trino.plugin.iceberg.IcebergTableName.tableNameWithType;
import static io.trino.plugin.iceberg.IcebergUtil.COLUMN_TRINO_NOT_NULL_PROPERTY;
import static io.trino.plugin.iceberg.IcebergUtil.COLUMN_TRINO_TYPE_ID_PROPERTY;
import static io.trino.plugin.iceberg.IcebergUtil.TRINO_TABLE_COMMENT_CACHE_PREVENTED;
import static io.trino.plugin.iceberg.IcebergUtil.TRINO_TABLE_METADATA_INFO_VALID_FOR;
import static io.trino.plugin.iceberg.IcebergUtil.buildSchemaIndexes;
import static io.trino.plugin.iceberg.IcebergUtil.getColumnMetadatas;
import static io.trino.plugin.iceberg.IcebergUtil.getIcebergTableWithMetadata;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionColumn;
import static io.trino.plugin.iceberg.IcebergUtil.getTableComment;
import static io.trino.plugin.iceberg.IcebergUtil.isGcEnabled;
import static io.trino.plugin.iceberg.IcebergUtil.quotedTableName;
import static io.trino.plugin.iceberg.TableType.MATERIALIZED_VIEW_STORAGE;
import static io.trino.plugin.iceberg.TrinoMetricsReporter.TRINO_METRICS_REPORTER;
import static io.trino.plugin.iceberg.catalog.glue.GlueIcebergUtil.getMaterializedViewTableInput;
import static io.trino.plugin.iceberg.catalog.glue.GlueIcebergUtil.getTableInput;
import static io.trino.plugin.iceberg.catalog.glue.GlueIcebergUtil.getViewTableInput;
import static io.trino.spi.StandardErrorCode.ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.UNSUPPORTED_TABLE_TYPE;
import static io.trino.spi.connector.SchemaTableName.schemaTableName;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TypeUtils.containsTimestampWithTimeZone;
import static java.lang.Boolean.parseBoolean;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Map.entry;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static org.apache.iceberg.BaseMetastoreTableOperations.METADATA_LOCATION_PROP;
import static org.apache.iceberg.CatalogUtil.dropTableData;

public class TrinoGlueCatalog
        extends AbstractTrinoCatalog
{
    private static final Logger LOG = Logger.get(TrinoGlueCatalog.class);

    private static final int PER_QUERY_CACHES_SIZE = 1000;
    private static final Pattern METADATA_PATTERN = Pattern.compile("/metadata/[^/]*$");

    private final String trinoVersion;
    private final boolean cacheTableMetadata;
    private final Optional<String> defaultSchemaLocation;
    private final StatsRecordingGlueClient glueClient;
    private final boolean hideMaterializedViewStorageTable;
    private final boolean isUsingSystemSecurity;
    private final Executor metadataFetchingExecutor;
    private final ExecutorService icebergScanExecutor;

    private final Cache<SchemaTableName, Table> glueTableCache = EvictableCacheBuilder.newBuilder()
            // Even though this is query-scoped, this still needs to be bounded. information_schema queries can access large number of tables.
            .maximumSize(Math.max(PER_QUERY_CACHES_SIZE, IcebergMetadata.GET_METADATA_BATCH_SIZE))
            .build();

    private final Cache<SchemaTableName, TableMetadata> tableMetadataCache = EvictableCacheBuilder.newBuilder()
            .maximumSize(PER_QUERY_CACHES_SIZE)
            .build();
    private final Cache<SchemaTableName, ConnectorViewDefinition> viewCache = EvictableCacheBuilder.newBuilder()
            .maximumSize(PER_QUERY_CACHES_SIZE)
            .build();
    private final Cache<SchemaTableName, MaterializedViewData> materializedViewCache = EvictableCacheBuilder.newBuilder()
            .maximumSize(PER_QUERY_CACHES_SIZE)
            .build();

    public TrinoGlueCatalog(
            CatalogName catalogName,
            TrinoFileSystemFactory fileSystemFactory,
            ForwardingFileIoFactory fileIoFactory,
            TypeManager typeManager,
            boolean cacheTableMetadata,
            IcebergTableOperationsProvider tableOperationsProvider,
            String trinoVersion,
            StatsRecordingGlueClient glueClient,
            boolean isUsingSystemSecurity,
            Optional<String> defaultSchemaLocation,
            boolean useUniqueTableLocation,
            boolean hideMaterializedViewStorageTable,
            Executor metadataFetchingExecutor,
            ExecutorService icebergScanExecutor)
    {
        super(catalogName, useUniqueTableLocation, typeManager, tableOperationsProvider, fileSystemFactory, fileIoFactory);
        this.trinoVersion = requireNonNull(trinoVersion, "trinoVersion is null");
        this.cacheTableMetadata = cacheTableMetadata;
        this.glueClient = requireNonNull(glueClient, "glueClient is null");
        this.isUsingSystemSecurity = isUsingSystemSecurity;
        this.defaultSchemaLocation = requireNonNull(defaultSchemaLocation, "defaultSchemaLocation is null");
        this.hideMaterializedViewStorageTable = hideMaterializedViewStorageTable;
        this.metadataFetchingExecutor = requireNonNull(metadataFetchingExecutor, "metadataFetchingExecutor is null");
        this.icebergScanExecutor = requireNonNull(icebergScanExecutor, "icebergScanExecutor is null");
    }

    @Override
    public boolean namespaceExists(ConnectorSession session, String namespace)
    {
        if (!namespace.equals(namespace.toLowerCase(ENGLISH))) {
            // Currently, Trino schemas are always lowercase, so this one cannot exist (https://github.com/trinodb/trino/issues/17)
            // In fact, Glue stores database names lowercase only (but accepted mixed case on lookup).
            return false;
        }
        try {
            glueClient.getDatabase(namespace);
            return true;
        }
        catch (EntityNotFoundException e) {
            return false;
        }
        catch (SdkException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
        }
    }

    @Override
    public List<String> listNamespaces(ConnectorSession session)
    {
        try {
            return glueClient.listDatabases();
        }
        catch (SdkException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
        }
    }

    private List<String> listNamespaces(ConnectorSession session, Optional<String> namespace)
    {
        if (namespace.isPresent()) {
            return ImmutableList.of(namespace.get());
        }
        return listNamespaces(session);
    }

    @Override
    public void dropNamespace(ConnectorSession session, String namespace)
    {
        try {
            glueTableCache.invalidateAll();
            glueClient.dropDatabase(namespace);
        }
        catch (EntityNotFoundException e) {
            throw new SchemaNotFoundException(namespace, e);
        }
        catch (SdkException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
        }
    }

    @Override
    public Map<String, Object> loadNamespaceMetadata(ConnectorSession session, String namespace)
    {
        try {
            Database database = glueClient.getDatabase(namespace);
            ImmutableMap.Builder<String, Object> metadata = ImmutableMap.builder();
            if (database.locationUri() != null) {
                metadata.put(LOCATION_PROPERTY, database.locationUri());
            }
            return metadata.buildOrThrow();
        }
        catch (EntityNotFoundException e) {
            throw new SchemaNotFoundException(namespace, e);
        }
        catch (SdkException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
        }
    }

    @Override
    public Optional<TrinoPrincipal> getNamespacePrincipal(ConnectorSession session, String namespace)
    {
        return Optional.empty();
    }

    @Override
    public void createNamespace(ConnectorSession session, String namespace, Map<String, Object> properties, TrinoPrincipal owner)
    {
        checkArgument(owner.getType() == PrincipalType.USER, "Owner type must be USER");
        checkArgument(owner.getPrincipalName().equals(session.getUser()), "Explicit schema owner is not supported");

        try {
            glueClient.createDatabase(createDatabaseInput(namespace, properties));
        }
        catch (AlreadyExistsException e) {
            throw new SchemaAlreadyExistsException(namespace, e);
        }
        catch (SdkException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
        }
    }

    private static DatabaseInput createDatabaseInput(String namespace, Map<String, Object> properties)
    {
        DatabaseInput.Builder databaseInput = DatabaseInput.builder().name(namespace);
        properties.forEach((property, value) -> {
            switch (property) {
                case LOCATION_PROPERTY -> databaseInput.locationUri((String) value);
                default -> throw new IllegalArgumentException("Unrecognized property: " + property);
            }
        });

        return databaseInput.build();
    }

    @Override
    public void setNamespacePrincipal(ConnectorSession session, String namespace, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setNamespacePrincipal is not supported for Iceberg Glue catalogs");
    }

    @Override
    public void renameNamespace(ConnectorSession session, String source, String target)
    {
        throw new TrinoException(NOT_SUPPORTED, "renameNamespace is not supported for Iceberg Glue catalogs");
    }

    @Override
    public List<TableInfo> listTables(ConnectorSession session, Optional<String> namespace)
    {
        return listTables(session, namespace, _ -> true);
    }

    @Override
    public List<SchemaTableName> listIcebergTables(ConnectorSession session, List<String> filter)
    {
        if (filter.isEmpty()) {
            return listTables(session, Optional.empty(), table -> isIcebergTable(table.parameters())).stream()
                    .map(TableInfo::tableName)
                    .collect(toImmutableList());
        }
        return filter.stream()
                .flatMap(namespace -> listTables(session, Optional.of(namespace), table -> isIcebergTable(table.parameters())).stream())
                .map(TableInfo::tableName)
                .collect(toImmutableList());
    }

    private List<TableInfo> listTables(
            ConnectorSession session,
            Optional<String> namespace,
            Predicate<Table> tablePredicate)
    {
        List<Callable<List<TableInfo>>> tasks = listNamespaces(session, namespace).stream()
                .map(glueNamespace -> (Callable<List<TableInfo>>) () -> getGlueTablesWithExceptionHandling(glueNamespace)
                        .filter(tablePredicate)
                        .map(table -> mapToTableInfo(glueNamespace, table))
                        .collect(toImmutableList()))
                .collect(toImmutableList());
        try {
            return processWithAdditionalThreads(tasks, metadataFetchingExecutor).stream()
                    .flatMap(Collection::stream)
                    .collect(toImmutableList());
        }
        catch (ExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw new RuntimeException(e.getCause());
        }
    }

    private TableInfo mapToTableInfo(String glueNamespace, Table table)
    {
        return new TableInfo(
                new SchemaTableName(glueNamespace, table.name()),
                TableInfo.ExtendedRelationType.fromTableTypeAndComment(getTableType(table), table.parameters().get(TABLE_COMMENT)));
    }

    private List<Map.Entry<SchemaTableName, Table>> listGlueTables(
            ConnectorSession session,
            Optional<String> namespace,
            Predicate<Table> tablePredicate)
    {
        List<Callable<List<Map.Entry<SchemaTableName, Table>>>> tasks = listNamespaces(session, namespace).stream()
                .map(glueNamespace -> (Callable<List<Map.Entry<SchemaTableName, Table>>>) () -> getGlueTablesWithExceptionHandling(glueNamespace)
                        .filter(tablePredicate)
                        .map(table -> entry(new SchemaTableName(glueNamespace, table.name()), table))
                        .collect(toImmutableList()))
                .collect(toImmutableList());
        try {
            return processWithAdditionalThreads(tasks, metadataFetchingExecutor).stream()
                    .flatMap(Collection::stream)
                    .collect(toImmutableList());
        }
        catch (ExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw new RuntimeException(e.getCause());
        }
    }

    @Override
    public Optional<Iterator<RelationColumnsMetadata>> streamRelationColumns(
            ConnectorSession session,
            Optional<String> namespace,
            UnaryOperator<Set<SchemaTableName>> relationFilter,
            Predicate<SchemaTableName> isRedirected)
    {
        ImmutableList.Builder<RelationColumnsMetadata> unfilteredResult = ImmutableList.builder();
        ImmutableList.Builder<RelationColumnsMetadata> filteredResult = ImmutableList.builder();
        Map<SchemaTableName, Table> unprocessed = new HashMap<>();

        listNamespaces(session, namespace).stream()
                .flatMap(glueNamespace -> getGlueTablesWithExceptionHandling(glueNamespace)
                        .map(table -> entry(new SchemaTableName(glueNamespace, table.name()), table)))
                .forEach(entry -> {
                    SchemaTableName name = entry.getKey();
                    Table table = entry.getValue();
                    String tableType = getTableType(table);
                    Map<String, String> tableParameters = table.parameters();
                    if (isTrinoMaterializedView(tableType, tableParameters)) {
                        IcebergMaterializedViewDefinition definition = decodeMaterializedViewData(table.viewOriginalText());
                        unfilteredResult.add(RelationColumnsMetadata.forMaterializedView(name, toSpiMaterializedViewColumns(definition.columns())));
                    }
                    else if (isTrinoView(tableType, tableParameters)) {
                        ConnectorViewDefinition definition = ViewReaderUtil.PrestoViewReader.decodeViewData(table.viewOriginalText());
                        unfilteredResult.add(RelationColumnsMetadata.forView(name, definition.getColumns()));
                    }
                    else if (isRedirected.test(name)) {
                        unfilteredResult.add(RelationColumnsMetadata.forRedirectedTable(name));
                    }
                    else if (!isIcebergTable(tableParameters)) {
                        // This can be e.g. Hive, Delta table, a Hive view, etc. Skip for columns listing
                    }
                    else {
                        Optional<List<ColumnMetadata>> columnMetadata = getCachedColumnMetadata(table);
                        if (columnMetadata.isPresent()) {
                            unfilteredResult.add(RelationColumnsMetadata.forTable(name, columnMetadata.get()));
                        }
                        else {
                            unprocessed.put(name, table);
                            if (unprocessed.size() >= PER_QUERY_CACHES_SIZE) {
                                getColumnsFromIcebergMetadata(session, unprocessed, relationFilter, filteredResult::add);
                                unprocessed.clear();
                            }
                        }
                    }
                });

        if (!unprocessed.isEmpty()) {
            getColumnsFromIcebergMetadata(session, unprocessed, relationFilter, filteredResult::add);
        }

        List<RelationColumnsMetadata> unfilteredResultList = unfilteredResult.build();
        Set<SchemaTableName> availableNames = relationFilter.apply(unfilteredResultList.stream()
                .map(RelationColumnsMetadata::name)
                .collect(toImmutableSet()));

        return Optional.of(Stream.concat(
                        unfilteredResultList.stream()
                                .filter(commentMetadata -> availableNames.contains(commentMetadata.name())),
                        filteredResult.build().stream())
                .iterator());
    }

    private void getColumnsFromIcebergMetadata(
            ConnectorSession session,
            Map<SchemaTableName, Table> glueTables, // only Iceberg tables
            UnaryOperator<Set<SchemaTableName>> relationFilter,
            Consumer<RelationColumnsMetadata> resultsCollector)
    {
        for (SchemaTableName tableName : relationFilter.apply(glueTables.keySet())) {
            Table table = glueTables.get(tableName);
            // potentially racy with invalidation, but TrinoGlueCatalog is session-scoped
            uncheckedCacheGet(glueTableCache, tableName, () -> table);
            List<ColumnMetadata> columns;
            try {
                org.apache.iceberg.Table icebergTable = loadTable(session, tableName);
                columns = getColumnMetadatas(icebergTable.schema(), getPartitionColumn(icebergTable, typeManager), typeManager, TableUtil.formatVersion(icebergTable));
            }
            catch (RuntimeException e) {
                logSkippedRelation(e, tableName);
                continue;
            }
            resultsCollector.accept(RelationColumnsMetadata.forTable(tableName, columns));
        }
    }

    @Override
    public Optional<Iterator<RelationCommentMetadata>> streamRelationComments(
            ConnectorSession session,
            Optional<String> namespace,
            UnaryOperator<Set<SchemaTableName>> relationFilter,
            Predicate<SchemaTableName> isRedirected)
    {
        if (!cacheTableMetadata) {
            return Optional.empty();
        }

        ImmutableList.Builder<RelationCommentMetadata> unfilteredResult = ImmutableList.builder();
        ImmutableList.Builder<RelationCommentMetadata> filteredResult = ImmutableList.builder();
        Map<SchemaTableName, Table> unprocessed = new HashMap<>();

        listNamespaces(session, namespace).stream()
                .flatMap(glueNamespace -> getGlueTablesWithExceptionHandling(glueNamespace)
                        .map(table -> entry(new SchemaTableName(glueNamespace, table.name()), table)))
                .forEach(entry -> {
                    SchemaTableName name = entry.getKey();
                    Table table = entry.getValue();
                    String tableType = getTableType(table);
                    Map<String, String> tableParameters = table.parameters();
                    if (isTrinoMaterializedView(tableType, tableParameters)) {
                        Optional<String> comment = decodeMaterializedViewData(table.viewOriginalText()).comment();
                        unfilteredResult.add(RelationCommentMetadata.forRelation(name, comment));
                    }
                    else if (isTrinoView(tableType, tableParameters)) {
                        Optional<String> comment = ViewReaderUtil.PrestoViewReader.decodeViewData(table.viewOriginalText()).getComment();
                        unfilteredResult.add(RelationCommentMetadata.forRelation(name, comment));
                    }
                    else if (isRedirected.test(name)) {
                        unfilteredResult.add(RelationCommentMetadata.forRedirectedTable(name));
                    }
                    else if (!isIcebergTable(tableParameters)) {
                        // This can be e.g. Hive, Delta table, a Hive view, etc. Would be returned by listTables, so do not skip it
                        unfilteredResult.add(RelationCommentMetadata.forRelation(name, Optional.empty()));
                    }
                    else {
                        String metadataLocation = tableParameters.get(METADATA_LOCATION_PROP);
                        String metadataValidForMetadata = tableParameters.get(TRINO_TABLE_METADATA_INFO_VALID_FOR);
                        boolean tableCommentWasCached = tableParameters.getOrDefault(TRINO_TABLE_COMMENT_CACHE_PREVENTED, "false").equals("false");
                        if (metadataValidForMetadata != null && metadataValidForMetadata.equals(metadataLocation) && tableCommentWasCached) {
                            Optional<String> comment = Optional.ofNullable(tableParameters.get(TABLE_COMMENT));
                            unfilteredResult.add(RelationCommentMetadata.forRelation(name, comment));
                        }
                        else {
                            unprocessed.put(name, table);
                            if (unprocessed.size() >= PER_QUERY_CACHES_SIZE) {
                                getCommentsFromIcebergMetadata(session, unprocessed, relationFilter, filteredResult::add);
                                unprocessed.clear();
                            }
                        }
                    }
                });

        if (!unprocessed.isEmpty()) {
            getCommentsFromIcebergMetadata(session, unprocessed, relationFilter, filteredResult::add);
        }

        List<RelationCommentMetadata> unfilteredResultList = unfilteredResult.build();
        Set<SchemaTableName> availableNames = relationFilter.apply(unfilteredResultList.stream()
                .map(RelationCommentMetadata::name)
                .collect(toImmutableSet()));

        return Optional.of(Stream.concat(
                        unfilteredResultList.stream()
                                .filter(commentMetadata -> availableNames.contains(commentMetadata.name())),
                        filteredResult.build().stream())
                .iterator());
    }

    private void getCommentsFromIcebergMetadata(
            ConnectorSession session,
            Map<SchemaTableName, Table> glueTables, // only Iceberg tables
            UnaryOperator<Set<SchemaTableName>> relationFilter,
            Consumer<RelationCommentMetadata> resultsCollector)
    {
        for (SchemaTableName tableName : relationFilter.apply(glueTables.keySet())) {
            Table table = glueTables.get(tableName);
            // potentially racy with invalidation, but TrinoGlueCatalog is session-scoped
            uncheckedCacheGet(glueTableCache, tableName, () -> table);
            Optional<String> comment;
            try {
                comment = getTableComment(loadTable(session, tableName));
            }
            catch (RuntimeException e) {
                logSkippedRelation(e, tableName);
                continue;
            }
            resultsCollector.accept(RelationCommentMetadata.forRelation(tableName, comment));
        }
    }

    private static void logSkippedRelation(RuntimeException exception, SchemaTableName tableName)
    {
        if (isNotFoundException(exception)) {
            // A concurrently deleted table is legitimate, so do not warn about it.
            LOG.debug(exception, "Skipping table with missing metadata: %s", tableName);
        }
        else {
            LOG.warn(exception, "Skipping table with unreadable metadata: %s", tableName);
        }
    }

    @Override
    public boolean supportsConcurrentMetadata()
    {
        return true;
    }

    @Override
    public BaseTable loadTable(ConnectorSession session, SchemaTableName table)
    {
        if (viewCache.asMap().containsKey(table) || materializedViewCache.asMap().containsKey(table)) {
            throw new TableNotFoundException(table);
        }

        TableMetadata metadata;
        try {
            metadata = uncheckedCacheGet(
                    tableMetadataCache,
                    table,
                    () -> {
                        TableOperations operations = tableOperationsProvider.createTableOperations(
                                this,
                                session,
                                table.getSchemaName(),
                                table.getTableName(),
                                Optional.empty(),
                                Optional.empty());
                        return buildSchemaIndexes(new BaseTable(operations, quotedTableName(table), TRINO_METRICS_REPORTER).operations().current());
                    });
        }
        catch (UncheckedExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw e;
        }

        return getIcebergTableWithMetadata(
                this,
                tableOperationsProvider,
                session,
                table,
                metadata);
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> tryGetColumnMetadata(ConnectorSession session, List<SchemaTableName> tables)
    {
        if (!cacheTableMetadata) {
            return ImmutableMap.of();
        }

        ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>> metadatas = ImmutableMap.builder();
        for (SchemaTableName tableName : tables) {
            Optional<List<ColumnMetadata>> columnMetadata;
            try {
                columnMetadata = getCachedColumnMetadata(tableName);
            }
            catch (TableNotFoundException ignore) {
                // Table disappeared during listing.
                continue;
            }
            catch (RuntimeException e) {
                // Handle exceptions gracefully during metadata listing. Log, because we're catching broadly.
                LOG.warn(e, "Failed to access get metadata of table %s during bulk retrieval of table columns", tableName);
                continue;
            }
            columnMetadata.ifPresent(columns -> metadatas.put(tableName, columns));
        }
        return metadatas.buildOrThrow();
    }

    private Optional<List<ColumnMetadata>> getCachedColumnMetadata(SchemaTableName tableName)
    {
        if (!cacheTableMetadata || viewCache.asMap().containsKey(tableName) || materializedViewCache.asMap().containsKey(tableName)) {
            return Optional.empty();
        }

        Table glueTable = getTable(tableName, false);
        return getCachedColumnMetadata(glueTable);
    }

    private Optional<List<ColumnMetadata>> getCachedColumnMetadata(Table glueTable)
    {
        if (!cacheTableMetadata) {
            return Optional.empty();
        }

        Map<String, String> tableParameters = glueTable.parameters();
        String metadataLocation = tableParameters.get(METADATA_LOCATION_PROP);
        String metadataValidForMetadata = tableParameters.get(TRINO_TABLE_METADATA_INFO_VALID_FOR);
        Optional<StorageDescriptor> storageDescriptor = Optional.ofNullable(glueTable.storageDescriptor());
        if (metadataLocation == null || !metadataLocation.equals(metadataValidForMetadata) ||
                storageDescriptor.isEmpty() ||
                !storageDescriptor.get().hasColumns()) {
            return Optional.empty();
        }

        List<Column> glueColumns = storageDescriptor.get().columns();
        if (glueColumns.stream().noneMatch(column -> column.parameters().containsKey(COLUMN_TRINO_TYPE_ID_PROPERTY))) {
            // No column has type parameter, maybe the parameters were erased
            return Optional.empty();
        }

        ImmutableList.Builder<ColumnMetadata> columns = ImmutableList.builderWithExpectedSize(glueColumns.size());
        for (Column glueColumn : glueColumns) {
            Map<String, String> columnParameters = glueColumn.parameters();
            String trinoTypeId = columnParameters.getOrDefault(COLUMN_TRINO_TYPE_ID_PROPERTY, glueColumn.type());
            boolean notNull = parseBoolean(columnParameters.getOrDefault(COLUMN_TRINO_NOT_NULL_PROPERTY, "false"));
            Type type = typeManager.fromPersistedSqlType(trinoTypeId);
            columns.add(ColumnMetadata.builder()
                    .setName(glueColumn.name())
                    .setType(type)
                    .setTimeZone(containsTimestampWithTimeZone(type) ? Optional.of(UTC_KEY) : Optional.empty())
                    .setComment(Optional.ofNullable(glueColumn.comment()))
                    .setNullable(!notNull)
                    .build());
        }
        return Optional.of(columns.build());
    }

    @Override
    public void dropTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        BaseTable table = loadTable(session, schemaTableName);
        TableMetadata metadata = table.operations().current();
        try {
            deleteTable(schemaTableName.getSchemaName(), schemaTableName.getTableName());
        }
        catch (SdkException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
        try {
            dropTableData(table.io(), metadata);
        }
        catch (RuntimeException e) {
            // If the snapshot file is not found, an exception will be thrown by the dropTableData function.
            // So log the exception and continue with deleting the table location
            LOG.warn(e, "Failed to delete table data referenced by metadata");
        }
        if (isGcEnabled(metadata)) {
            deleteTableDirectory(fileSystemFactory.create(session), schemaTableName, table.location());
        }
        invalidateTableCache(schemaTableName);
    }

    @Override
    public void dropCorruptedTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        Table table = dropTableFromMetastore(session, schemaTableName);
        String metadataLocation = table.parameters().get(METADATA_LOCATION_PROP);
        if (metadataLocation == null) {
            throw new TrinoException(ICEBERG_INVALID_METADATA, format("Table %s is missing [%s] property", schemaTableName, METADATA_LOCATION_PROP));
        }
        String tableLocation = METADATA_PATTERN.matcher(metadataLocation).replaceFirst("");
        deleteTableDirectory(fileSystemFactory.create(session), schemaTableName, tableLocation);
        invalidateTableCache(schemaTableName);
    }

    @Override
    public Transaction newCreateTableTransaction(
            ConnectorSession session,
            SchemaTableName schemaTableName,
            Schema schema,
            PartitionSpec partitionSpec,
            SortOrder sortOrder,
            Optional<String> location,
            Map<String, String> properties)
    {
        return newCreateTableTransaction(
                session,
                schemaTableName,
                schema,
                partitionSpec,
                sortOrder,
                location,
                properties,
                Optional.of(session.getUser()));
    }

    @Override
    public Transaction newCreateOrReplaceTableTransaction(
            ConnectorSession session,
            SchemaTableName schemaTableName,
            Schema schema,
            PartitionSpec partitionSpec,
            SortOrder sortOrder,
            String location,
            Map<String, String> properties)
    {
        return newCreateOrReplaceTableTransaction(
                session,
                schemaTableName,
                schema,
                partitionSpec,
                sortOrder,
                location,
                properties,
                Optional.of(session.getUser()));
    }

    @Override
    public void registerTable(ConnectorSession session, SchemaTableName schemaTableName, TableMetadata tableMetadata)
            throws TrinoException
    {
        TableInput tableInput = getTableInput(
                typeManager,
                schemaTableName.getTableName(),
                Optional.of(session.getUser()),
                tableMetadata,
                tableMetadata.location(),
                tableMetadata.metadataFileLocation(),
                ImmutableMap.of(),
                cacheTableMetadata);
        createTable(schemaTableName.getSchemaName(), tableInput);
    }

    @Override
    public void unregisterTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        dropTableFromMetastore(session, schemaTableName);
        invalidateTableCache(schemaTableName);
    }

    private Table dropTableFromMetastore(ConnectorSession session, SchemaTableName schemaTableName)
    {
        Table table = getTableAndCacheMetadata(session, schemaTableName)
                .orElseThrow(() -> new TableNotFoundException(schemaTableName));
        if (!isIcebergTable(table.parameters())) {
            throw new UnknownTableTypeException(schemaTableName);
        }

        try {
            deleteTable(schemaTableName.getSchemaName(), schemaTableName.getTableName());
        }
        catch (SdkException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
        return table;
    }

    @Override
    public void renameTable(ConnectorSession session, SchemaTableName from, SchemaTableName to)
    {
        boolean newTableCreated = false;
        try {
            Table table = getTableAndCacheMetadata(session, from)
                    .orElseThrow(() -> new TableNotFoundException(from));
            Map<String, String> tableParameters = new HashMap<>(table.parameters());
            FileIO io = loadTable(session, from).io();
            String metadataLocation = tableParameters.remove(METADATA_LOCATION_PROP);
            if (metadataLocation == null) {
                throw new TrinoException(ICEBERG_INVALID_METADATA, format("Table %s is missing [%s] property", from, METADATA_LOCATION_PROP));
            }
            TableMetadata metadata = TableMetadataParser.read(io.newInputFile(metadataLocation));
            TableInput tableInput = getTableInput(
                    typeManager,
                    to.getTableName(),
                    Optional.ofNullable(table.owner()),
                    metadata,
                    Optional.ofNullable(table.storageDescriptor()).map(StorageDescriptor::location).orElse(null),
                    metadataLocation,
                    tableParameters,
                    cacheTableMetadata);
            createTable(to.getSchemaName(), tableInput);
            newTableCreated = true;
            deleteTable(from.getSchemaName(), from.getTableName());
            invalidateTableCache(from);
        }
        catch (RuntimeException e) {
            if (newTableCreated) {
                try {
                    deleteTable(to.getSchemaName(), to.getTableName());
                }
                catch (RuntimeException cleanupException) {
                    if (!cleanupException.equals(e)) {
                        e.addSuppressed(cleanupException);
                    }
                }
            }
            throw e;
        }
    }

    private Optional<Table> getTableAndCacheMetadata(ConnectorSession session, SchemaTableName schemaTableName)
    {
        Table table;
        try {
            table = getTable(schemaTableName, false);
        }
        catch (TableNotFoundException e) {
            return Optional.empty();
        }

        String tableType = getTableType(table);
        Map<String, String> parameters = table.parameters();
        if (isIcebergTable(parameters) && !tableMetadataCache.asMap().containsKey(schemaTableName)) {
            if (viewCache.asMap().containsKey(schemaTableName) || materializedViewCache.asMap().containsKey(schemaTableName)) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Glue table cache inconsistency. Table cannot also be a view/materialized view");
            }

            String metadataLocation = parameters.get(METADATA_LOCATION_PROP);
            try {
                // Cache the TableMetadata while we have the Table retrieved anyway
                // Note: this is racy from cache invalidation perspective, but it should not matter here
                uncheckedCacheGet(tableMetadataCache, schemaTableName, () -> buildSchemaIndexes(TableMetadataParser.read(fileIoFactory.create(fileSystemFactory.create(session), isUseFileSizeFromMetadata(session)), metadataLocation)));
            }
            catch (RuntimeException e) {
                LOG.warn(e, "Failed to cache table metadata from table at %s", metadataLocation);
            }
        }
        else if (isTrinoMaterializedView(tableType, parameters)) {
            if (viewCache.asMap().containsKey(schemaTableName) || tableMetadataCache.asMap().containsKey(schemaTableName)) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Glue table cache inconsistency. Materialized View cannot also be a table or view");
            }

            try {
                // Note: this is racy from cache invalidation perspective, but it should not matter here
                uncheckedCacheGet(materializedViewCache, schemaTableName, () -> {
                    ConnectorMaterializedViewDefinition materializedView = createMaterializedViewDefinition(schemaTableName, table);
                    return new MaterializedViewData(
                            materializedView,
                            Optional.ofNullable(parameters.get(METADATA_LOCATION_PROP)));
                });
            }
            catch (RuntimeException e) {
                LOG.warn(e, "Failed to cache materialized view from %s", schemaTableName);
            }
        }
        else if (isTrinoView(tableType, parameters) && !viewCache.asMap().containsKey(schemaTableName)) {
            if (materializedViewCache.asMap().containsKey(schemaTableName) || tableMetadataCache.asMap().containsKey(schemaTableName)) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Glue table cache inconsistency. View cannot also be a materialized view or table");
            }

            try {
                TrinoViewUtil.getView(
                                Optional.ofNullable(table.viewOriginalText()),
                                tableType,
                                parameters,
                                Optional.ofNullable(table.owner()))
                        .ifPresent(viewDefinition -> {
                            // Note: this is racy from cache invalidation perspective, but it should not matter here
                            uncheckedCacheGet(viewCache, schemaTableName, () -> viewDefinition);
                        });
            }
            catch (RuntimeException e) {
                LOG.warn(e, "Failed to cache view from %s", schemaTableName);
            }
        }

        return Optional.of(table);
    }

    @Override
    public String defaultTableLocation(ConnectorSession session, SchemaTableName schemaTableName)
    {
        String databaseLocation = glueClient.getDatabase(schemaTableName.getSchemaName())
                .locationUri();

        String tableName = createNewTableName(schemaTableName.getTableName());

        if (databaseLocation == null) {
            if (defaultSchemaLocation.isEmpty()) {
                throw new TrinoException(
                        HIVE_DATABASE_LOCATION_ERROR,
                        format("Schema '%s' location cannot be determined. " +
                                        "Either set the 'location' property when creating the schema, or set the 'hive.metastore.glue.default-warehouse-dir' " +
                                        "catalog property.",
                                schemaTableName.getSchemaName()));
            }
            String schemaDirectoryName = schemaTableName.getSchemaName() + ".db";
            databaseLocation = appendPath(defaultSchemaLocation.get(), schemaDirectoryName);
        }

        return appendPath(databaseLocation, tableName);
    }

    @Override
    public void setTablePrincipal(ConnectorSession session, SchemaTableName schemaTableName, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setTablePrincipal is not supported for Iceberg Glue catalogs");
    }

    @Override
    public void createView(ConnectorSession session, SchemaTableName schemaViewName, ConnectorViewDefinition definition, Map<String, Object> viewProperties, boolean replace)
    {
        if (!viewProperties.isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Glue catalog does not support creating views with properties");
        }

        // If a view is created between listing the existing view and calling createTable, retry
        TableInput viewTableInput = getViewTableInput(
                schemaViewName.getTableName(),
                encodeViewData(definition),
                session.getUser(),
                createViewProperties(session, trinoVersion, TRINO_CREATED_BY_VALUE));
        Failsafe.with(RetryPolicy.builder()
                        .withMaxRetries(3)
                        .withDelay(Duration.ofMillis(100))
                        .handleIf(throwable -> replace && !(throwable instanceof ViewAlreadyExistsException))
                        .abortOn(TrinoFileSystem::isUnrecoverableException)
                        .build())
                .run(() -> doCreateView(session, schemaViewName, viewTableInput, replace));
    }

    private void doCreateView(ConnectorSession session, SchemaTableName schemaViewName, TableInput viewTableInput, boolean replace)
    {
        Optional<Table> existing = getTableAndCacheMetadata(session, schemaViewName);
        if (existing.isPresent()) {
            if (!replace || !isTrinoView(getTableType(existing.get()), existing.get().parameters())) {
                // TODO: ViewAlreadyExists is misleading if the name is used by a table https://github.com/trinodb/trino/issues/10037
                throw new ViewAlreadyExistsException(schemaViewName);
            }

            updateTable(schemaViewName.getSchemaName(), viewTableInput);
            return;
        }

        try {
            createTable(schemaViewName.getSchemaName(), viewTableInput);
        }
        catch (AlreadyExistsException e) {
            throw new ViewAlreadyExistsException(schemaViewName);
        }
    }

    @Override
    public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
    {
        boolean newTableCreated = false;
        try {
            Table existingView = getTableAndCacheMetadata(session, source)
                    .orElseThrow(() -> new TableNotFoundException(source));
            viewCache.invalidate(source);
            TableInput viewTableInput = getViewTableInput(
                    target.getTableName(),
                    existingView.viewOriginalText(),
                    existingView.owner(),
                    createViewProperties(session, trinoVersion, TRINO_CREATED_BY_VALUE));
            createTable(target.getSchemaName(), viewTableInput);
            newTableCreated = true;
            deleteTable(source.getSchemaName(), source.getTableName());
        }
        catch (Exception e) {
            if (newTableCreated) {
                try {
                    deleteTable(target.getSchemaName(), target.getTableName());
                }
                catch (Exception cleanupException) {
                    if (!cleanupException.equals(e)) {
                        e.addSuppressed(cleanupException);
                    }
                }
            }
            throw e;
        }
    }

    @Override
    public void setViewPrincipal(ConnectorSession session, SchemaTableName schemaViewName, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setViewPrincipal is not supported for Iceberg Glue catalogs");
    }

    @Override
    public void dropView(ConnectorSession session, SchemaTableName schemaViewName)
    {
        if (getView(session, schemaViewName).isEmpty()) {
            throw new ViewNotFoundException(schemaViewName);
        }

        try {
            viewCache.invalidate(schemaViewName);
            deleteTable(schemaViewName.getSchemaName(), schemaViewName.getTableName());
        }
        catch (SdkException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
    }

    @Override
    public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> namespace)
    {
        ImmutableMap.Builder<SchemaTableName, ConnectorViewDefinition> views = ImmutableMap.builder();
        for (Map.Entry<SchemaTableName, Table> tableEntry : listGlueTables(session, namespace, table -> isTrinoView(getTableType(table), table.parameters()))) {
            SchemaTableName name = tableEntry.getKey();
            Table table = tableEntry.getValue();
            TrinoViewUtil.getView(
                            Optional.ofNullable(table.viewOriginalText()),
                            getTableType(table),
                            table.parameters(),
                            Optional.ofNullable(table.owner()))
                    .ifPresent(viewDefinition -> {
                        views.put(name, viewDefinition);
                        if (!materializedViewCache.asMap().containsKey(name) && !tableMetadataCache.asMap().containsKey(name)) {
                            // Note: this is racy from cache invalidation perspective, but it should not matter here
                            uncheckedCacheGet(viewCache, name, () -> viewDefinition);
                            uncheckedCacheGet(glueTableCache, name, () -> table);
                        }
                    });
        }
        return views.buildOrThrow();
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
    {
        ConnectorViewDefinition cachedView = viewCache.getIfPresent(viewName);
        if (cachedView != null) {
            return Optional.of(cachedView);
        }

        if (tableMetadataCache.asMap().containsKey(viewName) || materializedViewCache.asMap().containsKey(viewName)) {
            // Entries in these caches are not views
            return Optional.empty();
        }

        Optional<Table> table = getTableAndCacheMetadata(session, viewName);
        if (table.isEmpty()) {
            return Optional.empty();
        }
        Table viewDefinition = table.get();
        return TrinoViewUtil.getView(
                Optional.ofNullable(viewDefinition.viewOriginalText()),
                getTableType(viewDefinition),
                viewDefinition.parameters(),
                Optional.ofNullable(viewDefinition.owner()));
    }

    @Override
    public void updateViewComment(ConnectorSession session, SchemaTableName viewName, Optional<String> comment)
    {
        ConnectorViewDefinition definition = getView(session, viewName)
                .orElseThrow(() -> new ViewNotFoundException(viewName));
        ConnectorViewDefinition newDefinition = new ConnectorViewDefinition(
                definition.getOriginalSql(),
                definition.getCatalog(),
                definition.getSchema(),
                definition.getColumns(),
                comment,
                definition.getOwner(),
                definition.isRunAsInvoker(),
                definition.getPath());

        updateView(session, viewName, newDefinition);
    }

    @Override
    public void updateViewColumnComment(ConnectorSession session, SchemaTableName viewName, String columnName, Optional<String> comment)
    {
        ConnectorViewDefinition definition = getView(session, viewName)
                .orElseThrow(() -> new ViewNotFoundException(viewName));
        ConnectorViewDefinition newDefinition = new ConnectorViewDefinition(
                definition.getOriginalSql(),
                definition.getCatalog(),
                definition.getSchema(),
                definition.getColumns().stream()
                        .map(currentViewColumn -> Objects.equals(columnName, currentViewColumn.getName()) ? new ConnectorViewDefinition.ViewColumn(currentViewColumn.getName(), currentViewColumn.getType(), comment) : currentViewColumn)
                        .collect(toImmutableList()),
                definition.getComment(),
                definition.getOwner(),
                definition.isRunAsInvoker(),
                definition.getPath());

        updateView(session, viewName, newDefinition);
    }

    private void updateView(ConnectorSession session, SchemaTableName viewName, ConnectorViewDefinition newDefinition)
    {
        TableInput viewTableInput = getViewTableInput(
                viewName.getTableName(),
                encodeViewData(newDefinition),
                session.getUser(),
                createViewProperties(session, trinoVersion, TRINO_CREATED_BY_VALUE));

        try {
            updateTable(viewName.getSchemaName(), viewTableInput);
        }
        catch (SdkException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
        }
    }

    @Override
    public void createMaterializedView(
            ConnectorSession session,
            SchemaTableName viewName,
            ConnectorMaterializedViewDefinition definition,
            Map<String, Object> materializedViewProperties,
            boolean replace,
            boolean ignoreExisting)
    {
        Optional<Table> existing = getTableAndCacheMetadata(session, viewName);

        if (existing.isPresent()) {
            if (!isTrinoMaterializedView(getTableType(existing.get()), existing.get().parameters())) {
                throw new TrinoException(UNSUPPORTED_TABLE_TYPE, "Existing table is not a Materialized View: " + viewName);
            }
            if (!replace) {
                if (ignoreExisting) {
                    return;
                }
                throw new TrinoException(ALREADY_EXISTS, "Materialized view already exists: " + viewName);
            }

            replaceMaterializedView(session, viewName, definition, materializedViewProperties);
            return;
        }

        if (hideMaterializedViewStorageTable) {
            Location storageMetadataLocation = createMaterializedViewStorage(session, viewName, definition, materializedViewProperties);
            TableInput materializedViewTableInput = getMaterializedViewTableInput(
                    viewName.getTableName(),
                    encodeMaterializedViewData(fromConnectorMaterializedViewDefinition(definition)),
                    isUsingSystemSecurity ? null : session.getUser(),
                    createMaterializedViewProperties(session, storageMetadataLocation));
            try {
                createTable(viewName.getSchemaName(), materializedViewTableInput);
            }
            catch (RuntimeException e) {
                try {
                    dropMaterializedViewStorage(session, fileSystemFactory.create(session), storageMetadataLocation.toString());
                }
                catch (Exception suppressed) {
                    LOG.warn(suppressed, "Failed to clean up metadata '%s' for materialized view '%s'", storageMetadataLocation, viewName);
                    if (e != suppressed) {
                        e.addSuppressed(suppressed);
                    }
                }
                throw e;
            }
        }
        else {
            createMaterializedViewWithStorageTable(session, viewName, definition, materializedViewProperties);
        }
    }

    private void replaceMaterializedView(
            ConnectorSession session,
            SchemaTableName viewName,
            ConnectorMaterializedViewDefinition definition,
            Map<String, Object> materializedViewProperties)
    {
        ConnectorMaterializedViewDefinition existingDefinition = getMaterializedView(session, viewName)
                .orElseThrow(() -> new TrinoException(ICEBERG_BAD_DATA, "Materialized view definition missing: " + viewName));
        SchemaTableName storageTableName = existingDefinition.getStorageTable()
                .map(CatalogSchemaTableName::getSchemaTableName)
                .orElseThrow(() -> new IllegalStateException("Storage table missing in definition of materialized view " + viewName));

        replaceMaterializedViewStorageTable(session, storageTableName, definition, materializedViewProperties, icebergScanExecutor);

        if (!isMaterializedViewStorage(storageTableName.getTableName())) {
            // Replace the existing view definition
            TableInput materializedViewTableInput = getMaterializedViewTableInput(
                    viewName.getTableName(),
                    encodeMaterializedViewData(fromConnectorMaterializedViewDefinition(definition)),
                    isUsingSystemSecurity ? null : session.getUser(),
                    createMaterializedViewProperties(session, storageTableName));
            updateTable(viewName.getSchemaName(), materializedViewTableInput);
        }
    }

    private void createMaterializedViewWithStorageTable(
            ConnectorSession session,
            SchemaTableName viewName,
            ConnectorMaterializedViewDefinition definition,
            Map<String, Object> materializedViewProperties)
    {
        // Create the storage table
        SchemaTableName storageTable = createMaterializedViewStorageTable(session, viewName, definition, materializedViewProperties);
        // Create a view indicating the storage table
        TableInput materializedViewTableInput = getMaterializedViewTableInput(
                viewName.getTableName(),
                encodeMaterializedViewData(fromConnectorMaterializedViewDefinition(definition)),
                isUsingSystemSecurity ? null : session.getUser(),
                createMaterializedViewProperties(session, storageTable));

        createTable(viewName.getSchemaName(), materializedViewTableInput);
    }

    @Override
    public void updateMaterializedViewComment(ConnectorSession session, SchemaTableName viewName, Optional<String> comment)
    {
        ConnectorMaterializedViewDefinition definition = doGetMaterializedView(session, viewName)
                .orElseThrow(() -> new ViewNotFoundException(viewName));
        ConnectorMaterializedViewDefinition newDefinition = new ConnectorMaterializedViewDefinition(
                definition.getOriginalSql(),
                definition.getStorageTable(),
                definition.getCatalog(),
                definition.getSchema(),
                definition.getColumns(),
                definition.getGracePeriod(),
                definition.getWhenStaleBehavior(),
                comment,
                definition.getOwner(),
                definition.getPath());

        updateMaterializedView(viewName, newDefinition);
    }

    @Override
    public void updateMaterializedViewColumnComment(ConnectorSession session, SchemaTableName viewName, String columnName, Optional<String> comment)
    {
        ConnectorMaterializedViewDefinition definition = doGetMaterializedView(session, viewName)
                .orElseThrow(() -> new ViewNotFoundException(viewName));
        ConnectorMaterializedViewDefinition newDefinition = new ConnectorMaterializedViewDefinition(
                definition.getOriginalSql(),
                definition.getStorageTable(),
                definition.getCatalog(),
                definition.getSchema(),
                definition.getColumns().stream()
                        .map(currentViewColumn -> Objects.equals(columnName, currentViewColumn.getName()) ? new ConnectorMaterializedViewDefinition.Column(currentViewColumn.getName(), currentViewColumn.getType(), comment) : currentViewColumn)
                        .collect(toImmutableList()),
                definition.getGracePeriod(),
                definition.getWhenStaleBehavior(),
                definition.getComment(),
                definition.getOwner(),
                definition.getPath());

        updateMaterializedView(viewName, newDefinition);
    }

    private void updateMaterializedView(SchemaTableName viewName, ConnectorMaterializedViewDefinition newDefinition)
    {
        Table table = getTable(viewName, false);
        TableInput materializedViewTableInput = getMaterializedViewTableInput(
                viewName.getTableName(),
                encodeMaterializedViewData(fromConnectorMaterializedViewDefinition(newDefinition)),
                table.owner(),
                table.parameters());
        try {
            updateTable(viewName.getSchemaName(), materializedViewTableInput);
        }
        catch (SdkException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
        }
    }

    @Override
    public void dropMaterializedView(ConnectorSession session, SchemaTableName viewName)
    {
        Table view = getTableAndCacheMetadata(session, viewName)
                .orElseThrow(() -> new MaterializedViewNotFoundException(viewName));

        if (!isTrinoMaterializedView(getTableType(view), view.parameters())) {
            throw new TrinoException(UNSUPPORTED_TABLE_TYPE, "Not a Materialized View: " + view.databaseName() + "." + view.name());
        }
        materializedViewCache.invalidate(viewName);
        dropMaterializedViewStorage(session, view);
        deleteTable(view.databaseName(), view.name());
    }

    private void dropMaterializedViewStorage(ConnectorSession session, Table view)
    {
        Map<String, String> parameters = view.parameters();
        String storageTableName = parameters.get(STORAGE_TABLE);
        if (storageTableName != null) {
            String storageSchema = Optional.ofNullable(parameters.get(STORAGE_SCHEMA))
                    .orElse(view.databaseName());
            try {
                dropTable(session, new SchemaTableName(storageSchema, storageTableName));
            }
            catch (TrinoException e) {
                LOG.warn(e, "Failed to drop storage table '%s.%s' for materialized view '%s'", storageSchema, storageTableName, view.name());
            }
        }
        else {
            String storageMetadataLocation = parameters.get(METADATA_LOCATION_PROP);
            checkState(storageMetadataLocation != null, "Storage location missing in definition of materialized view %s", view.name());
            try {
                dropMaterializedViewStorage(session, fileSystemFactory.create(session), storageMetadataLocation);
            }
            catch (IOException e) {
                LOG.warn(e, "Failed to delete storage table metadata '%s' for materialized view '%s'", storageMetadataLocation, view.name());
            }
        }
    }

    @Override
    public Map<SchemaTableName, ConnectorMaterializedViewDefinition> getMaterializedViews(ConnectorSession session, Optional<String> namespace)
    {
        ImmutableMap.Builder<SchemaTableName, ConnectorMaterializedViewDefinition> materializedViews = ImmutableMap.builder();
        for (Map.Entry<SchemaTableName, Table> tableEntry : listGlueTables(session, namespace, table -> isTrinoMaterializedView(getTableType(table), table.parameters()))) {
            SchemaTableName name = tableEntry.getKey();
            Table table = tableEntry.getValue();
            try {
                ConnectorMaterializedViewDefinition definition = createMaterializedViewDefinition(name, table);
                materializedViews.put(name, definition);
                if (!viewCache.asMap().containsKey(name) && !tableMetadataCache.asMap().containsKey(name)) {
                    // Note: this is racy from cache invalidation perspective, but it should not matter here
                    uncheckedCacheGet(materializedViewCache, name, () -> new MaterializedViewData(
                            definition,
                            Optional.ofNullable(table.parameters().get(METADATA_LOCATION_PROP))));
                    uncheckedCacheGet(glueTableCache, name, () -> table);
                }
            }
            catch (RuntimeException e) {
                LOG.warn(e, "Failed to get materialized view definition for %s", name);
            }
        }
        return materializedViews.buildOrThrow();
    }

    @Override
    protected Optional<ConnectorMaterializedViewDefinition> doGetMaterializedView(ConnectorSession session, SchemaTableName viewName)
    {
        MaterializedViewData materializedViewData = materializedViewCache.getIfPresent(viewName);
        if (materializedViewData != null) {
            return Optional.of(materializedViewData.connectorMaterializedViewDefinition);
        }

        if (tableMetadataCache.asMap().containsKey(viewName) || viewCache.asMap().containsKey(viewName)) {
            // Entries in these caches are not materialized views.
            return Optional.empty();
        }

        Optional<Table> maybeTable = getTableAndCacheMetadata(session, viewName);
        if (maybeTable.isEmpty()) {
            return Optional.empty();
        }

        Table table = maybeTable.get();
        if (!isTrinoMaterializedView(getTableType(table), table.parameters())) {
            return Optional.empty();
        }

        return Optional.of(createMaterializedViewDefinition(viewName, table));
    }

    private ConnectorMaterializedViewDefinition createMaterializedViewDefinition(
            SchemaTableName viewName,
            Table table)
    {
        Map<String, String> materializedViewParameters = table.parameters();
        String storageTable = materializedViewParameters.get(STORAGE_TABLE);
        String storageMetadataLocation = materializedViewParameters.get(METADATA_LOCATION_PROP);
        if ((storageTable == null) == (storageMetadataLocation == null)) {
            throw new TrinoException(ICEBERG_BAD_DATA, "Materialized view should have exactly one of the %s properties set: %s".formatted(
                    ImmutableList.of(STORAGE_TABLE, METADATA_LOCATION_PROP),
                    materializedViewParameters));
        }

        SchemaTableName storageTableName;
        if (storageTable != null) {
            String storageSchema = Optional.ofNullable(materializedViewParameters.get(STORAGE_SCHEMA))
                    .orElse(viewName.getSchemaName());
            storageTableName = new SchemaTableName(storageSchema, storageTable);

            if (table.viewOriginalText() == null) {
                throw new TrinoException(ICEBERG_BAD_DATA, "Materialized view did not have original text " + viewName);
            }
        }
        else {
            storageTableName = new SchemaTableName(viewName.getSchemaName(), tableNameWithType(viewName.getTableName(), MATERIALIZED_VIEW_STORAGE));
        }

        return getMaterializedViewDefinition(
                Optional.ofNullable(table.owner()),
                table.viewOriginalText(),
                storageTableName);
    }

    @Override
    public Optional<BaseTable> getMaterializedViewStorageTable(ConnectorSession session, SchemaTableName viewName)
    {
        String storageMetadataLocation;
        MaterializedViewData materializedViewData = materializedViewCache.getIfPresent(viewName);
        if (materializedViewData == null) {
            Optional<Table> maybeTable = getTableAndCacheMetadata(session, viewName);
            if (maybeTable.isEmpty()) {
                return Optional.empty();
            }
            Table materializedView = maybeTable.get();
            verify(isTrinoMaterializedView(getTableType(materializedView), materializedView.parameters()),
                    "getMaterializedViewStorageTable received a table, not a materialized view");

            // TODO getTableAndCacheMetadata saved the value in materializedViewCache, so we could just use that, except when conversion fails
            storageMetadataLocation = materializedView.parameters().get(METADATA_LOCATION_PROP);
            if (storageMetadataLocation == null) {
                throw new TrinoException(ICEBERG_INVALID_METADATA, "Storage location missing in definition of materialized view " + materializedView.name());
            }
        }
        else {
            storageMetadataLocation = materializedViewData.storageMetadataLocation
                    .orElseThrow(() -> new TrinoException(ICEBERG_INVALID_METADATA, "Storage location missing in definition of materialized view " + viewName));
        }

        SchemaTableName storageTableName = new SchemaTableName(viewName.getSchemaName(), tableNameWithType(viewName.getTableName(), MATERIALIZED_VIEW_STORAGE));
        IcebergTableOperations operations = tableOperationsProvider.createTableOperations(
                this,
                session,
                storageTableName.getSchemaName(),
                storageTableName.getTableName(),
                Optional.empty(),
                Optional.empty());

        try {
            TableMetadata metadata = getMaterializedViewTableMetadata(session, storageTableName, storageMetadataLocation);
            operations.initializeFromMetadata(metadata);
            return Optional.of(new BaseTable(operations, quotedTableName(storageTableName), TRINO_METRICS_REPORTER));
        }
        catch (UncheckedExecutionException e) {
            // Removed during reading
            if (e.getCause() instanceof NotFoundException) {
                return Optional.empty();
            }
            throw translateMetadataException(e.getCause(), storageTableName.toString());
        }
    }

    private TableMetadata getMaterializedViewTableMetadata(ConnectorSession session, SchemaTableName storageTableName, String storageMetadataLocation)
    {
        requireNonNull(storageTableName, "storageTableName is null");
        requireNonNull(storageMetadataLocation, "storageMetadataLocation is null");
        return uncheckedCacheGet(tableMetadataCache, storageTableName, () -> {
            TrinoFileSystem fileSystem = fileSystemFactory.create(session);
            return buildSchemaIndexes(TableMetadataParser.read(fileIoFactory.create(fileSystem, isUseFileSizeFromMetadata(session)), storageMetadataLocation));
        });
    }

    @Override
    public void renameMaterializedView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
    {
        boolean newTableCreated = false;
        try {
            Table glueTable = getTableAndCacheMetadata(session, source)
                    .orElseThrow(() -> new TableNotFoundException(source));
            materializedViewCache.invalidate(source);
            Map<String, String> tableParameters = glueTable.parameters();
            if (!isTrinoMaterializedView(getTableType(glueTable), tableParameters)) {
                throw new TrinoException(UNSUPPORTED_TABLE_TYPE, "Not a Materialized View: " + source);
            }
            TableInput tableInput = getMaterializedViewTableInput(target.getTableName(), glueTable.viewOriginalText(), glueTable.owner(), tableParameters);
            createTable(target.getSchemaName(), tableInput);
            newTableCreated = true;
            deleteTable(source.getSchemaName(), source.getTableName());
        }
        catch (RuntimeException e) {
            if (newTableCreated) {
                try {
                    deleteTable(target.getSchemaName(), target.getTableName());
                }
                catch (RuntimeException cleanupException) {
                    if (!cleanupException.equals(e)) {
                        e.addSuppressed(cleanupException);
                    }
                }
            }
            throw e;
        }
    }

    @Override
    public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName, String hiveCatalogName)
    {
        requireNonNull(session, "session is null");
        requireNonNull(tableName, "tableName is null");
        requireNonNull(hiveCatalogName, "hiveCatalogName is null");

        if (isHiveSystemSchema(tableName.getSchemaName())) {
            return Optional.empty();
        }

        // we need to chop off any "$partitions" and similar suffixes from table name while querying the metastore for the Table object
        int metadataMarkerIndex = tableName.getTableName().lastIndexOf('$');
        SchemaTableName tableNameBase = (metadataMarkerIndex == -1) ? tableName : schemaTableName(
                tableName.getSchemaName(),
                tableName.getTableName().substring(0, metadataMarkerIndex));

        Optional<Table> table = getTableAndCacheMetadata(session, new SchemaTableName(tableNameBase.getSchemaName(), tableNameBase.getTableName()));

        if (table.isEmpty() || VIRTUAL_VIEW.name().equals(getTableTypeNullable(table.get()))) {
            return Optional.empty();
        }
        if (!isIcebergTable(table.get().parameters())) {
            // After redirecting, use the original table name, with "$partitions" and similar suffixes
            return Optional.of(new CatalogSchemaTableName(hiveCatalogName, tableName));
        }
        return Optional.empty();
    }

    @Override
    protected void invalidateTableCache(SchemaTableName schemaTableName)
    {
        tableMetadataCache.invalidate(schemaTableName);
    }

    Table getTable(SchemaTableName tableName, boolean invalidateCaches)
    {
        if (invalidateCaches) {
            glueTableCache.invalidate(tableName);
        }

        try {
            return uncheckedCacheGet(glueTableCache, tableName, () -> {
                try {
                    return glueClient.getTable(tableName);
                }
                catch (EntityNotFoundException e) {
                    throw new TableNotFoundException(tableName, e);
                }
                catch (SdkException e) {
                    throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
                }
            });
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Get table request failed: " + requireNonNullElse(e.getMessage(), e), e.getCause());
        }
    }

    private Stream<Table> getGlueTablesWithExceptionHandling(String glueNamespace)
    {
        return stream(new AbstractIterator<>()
        {
            private Iterator<Table> delegate;

            @Override
            protected Table computeNext()
            {
                boolean firstCall = (delegate == null);
                try {
                    if (delegate == null) {
                        delegate = glueClient.streamTables(glueNamespace)
                                .iterator();
                    }

                    if (!delegate.hasNext()) {
                        return endOfData();
                    }
                    return delegate.next();
                }
                catch (EntityNotFoundException e) {
                    // database does not exist or deleted during iteration
                    return endOfData();
                }
                catch (AccessDeniedException e) {
                    // permission denied may actually mean "does not exist"
                    if (!firstCall) {
                        LOG.warn(e, "Permission denied when getting next batch of tables from namespace %s", glueNamespace);
                    }
                    return endOfData();
                }
                catch (SdkException e) {
                    throw new TrinoException(ICEBERG_CATALOG_ERROR, e);
                }
            }
        });
    }

    private void createTable(String schemaName, TableInput tableInput)
    {
        glueTableCache.invalidateAll();
        glueClient.createTable(schemaName, tableInput);
    }

    private void updateTable(String schemaName, TableInput tableInput)
    {
        glueTableCache.invalidateAll();
        glueClient.updateTable(schemaName, tableInput, Optional.empty());
    }

    private void deleteTable(String schema, String table)
    {
        glueTableCache.invalidateAll();
        glueClient.deleteTable(schema, table);
    }

    private record MaterializedViewData(
            ConnectorMaterializedViewDefinition connectorMaterializedViewDefinition,
            Optional<String> storageMetadataLocation)
    {
        private MaterializedViewData
        {
            requireNonNull(connectorMaterializedViewDefinition, "connectorMaterializedViewDefinition is null");
            requireNonNull(storageMetadataLocation, "storageMetadataLocation is null");
        }
    }
}
