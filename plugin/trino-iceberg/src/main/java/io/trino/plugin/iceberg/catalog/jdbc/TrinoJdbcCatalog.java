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
package io.trino.plugin.iceberg.catalog.jdbc;

import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.airlift.log.Logger;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.TableInfo;
import io.trino.metastore.TableInfo.ExtendedRelationType;
import io.trino.plugin.iceberg.IcebergUtil;
import io.trino.plugin.iceberg.IcebergViewProperties;
import io.trino.plugin.iceberg.catalog.AbstractTrinoCatalog;
import io.trino.plugin.iceberg.catalog.IcebergTableOperationsProvider;
import io.trino.plugin.iceberg.catalog.jdbc.IcebergJdbcCatalogConfig.SchemaVersion;
import io.trino.plugin.iceberg.fileio.ForwardingFileIoFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.type.TypeManager;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ClientPool;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.jdbc.JdbcClientPool;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.view.ReplaceViewVersion;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.UpdateViewProperties;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewBuilder;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewMetadataParser;
import org.apache.iceberg.view.ViewRepresentation;
import org.apache.iceberg.view.ViewVersion;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Maps.transformValues;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.filesystem.Locations.appendPath;
import static io.trino.plugin.base.util.ExecutorUtil.processWithAdditionalThreads;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_CATALOG_ERROR;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_UNSUPPORTED_VIEW_DIALECT;
import static io.trino.plugin.iceberg.IcebergSchemaProperties.LOCATION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergSchemaProperties.SUPPORTED_SCHEMA_PROPERTIES;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isUseFileSizeFromMetadata;
import static io.trino.plugin.iceberg.IcebergUtil.buildSchemaIndexes;
import static io.trino.plugin.iceberg.IcebergUtil.getIcebergTableWithMetadata;
import static io.trino.plugin.iceberg.IcebergUtil.isGcEnabled;
import static io.trino.plugin.iceberg.IcebergUtil.loadIcebergTable;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.CatalogUtil.dropTableData;
import static org.apache.iceberg.view.ViewProperties.COMMENT;

public class TrinoJdbcCatalog
        extends AbstractTrinoCatalog
{
    private static final Logger LOG = Logger.get(TrinoJdbcCatalog.class);
    private static final Pattern METADATA_SUFFIX_PATTERN = Pattern.compile("/metadata/[^/]*$");

    private static final int PER_QUERY_CACHE_SIZE = 1000;
    private static final int NAMESPACE_BATCH_SIZE = 500;
    private static final String TABLE_RECORD_TYPE = "TABLE";
    private static final String VIEW_RECORD_TYPE = "VIEW";

    private final JdbcCatalog jdbcCatalog;
    private final JdbcClientPool clientPool;
    private final IcebergJdbcClient jdbcClient;
    private final String defaultWarehouseDir;
    private final SchemaVersion schemaVersion;
    private final Executor metadataFetchingExecutor;
    private volatile SchemaVersion effectiveSchemaVersion;

    private final Cache<SchemaTableName, TableMetadata> tableMetadataCache = EvictableCacheBuilder.newBuilder()
            .maximumSize(PER_QUERY_CACHE_SIZE)
            .build();

    public TrinoJdbcCatalog(
            CatalogName catalogName,
            TypeManager typeManager,
            IcebergTableOperationsProvider tableOperationsProvider,
            JdbcCatalog jdbcCatalog,
            JdbcClientPool clientPool,
            IcebergJdbcClient jdbcClient,
            TrinoFileSystemFactory fileSystemFactory,
            ForwardingFileIoFactory fileIoFactory,
            boolean useUniqueTableLocation,
            String defaultWarehouseDir,
            SchemaVersion schemaVersion,
            Executor metadataFetchingExecutor)
    {
        super(catalogName, useUniqueTableLocation, typeManager, tableOperationsProvider, fileSystemFactory, fileIoFactory);
        this.jdbcCatalog = requireNonNull(jdbcCatalog, "jdbcCatalog is null");
        this.clientPool = requireNonNull(clientPool, "clientPool is null");
        this.jdbcClient = requireNonNull(jdbcClient, "jdbcClient is null");
        this.defaultWarehouseDir = requireNonNull(defaultWarehouseDir, "defaultWarehouseDir is null");
        this.schemaVersion = requireNonNull(schemaVersion, "schemaVersion is null");
        this.metadataFetchingExecutor = requireNonNull(metadataFetchingExecutor, "metadataFetchingExecutor is null");
        if (schemaVersion == SchemaVersion.V1) {
            this.effectiveSchemaVersion = SchemaVersion.V1;
        }
    }

    @Override
    public boolean namespaceExists(ConnectorSession session, String namespace)
    {
        return jdbcCatalog.namespaceExists(Namespace.of(namespace));
    }

    @Override
    public List<String> listNamespaces(ConnectorSession session)
    {
        return jdbcCatalog.listNamespaces().stream()
                .map(namespace -> namespace.level(0).toLowerCase(ENGLISH))
                .collect(toImmutableList());
    }

    @Override
    public Map<String, Object> loadNamespaceMetadata(ConnectorSession session, String namespace)
    {
        return jdbcCatalog.loadNamespaceMetadata(Namespace.of(namespace)).entrySet().stream()
                .filter(entry -> SUPPORTED_SCHEMA_PROPERTIES.contains(entry.getKey()))
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    @Override
    public Optional<TrinoPrincipal> getNamespacePrincipal(ConnectorSession session, String namespace)
    {
        return Optional.empty();
    }

    @Override
    public void createNamespace(ConnectorSession session, String namespace, Map<String, Object> properties, TrinoPrincipal owner)
    {
        try {
            jdbcCatalog.createNamespace(Namespace.of(namespace), transformValues(properties, String.class::cast));
        }
        catch (RuntimeException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to create a namespace " + namespace, e);
        }
    }

    @Override
    public void dropNamespace(ConnectorSession session, String namespace)
    {
        jdbcCatalog.dropNamespace(Namespace.of(namespace));
    }

    @Override
    public void setNamespacePrincipal(ConnectorSession session, String namespace, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setNamespacePrincipal is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public void renameNamespace(ConnectorSession session, String source, String target)
    {
        throw new TrinoException(NOT_SUPPORTED, "renameNamespace is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public List<TableInfo> listTables(ConnectorSession session, Optional<String> namespace)
    {
        boolean hasIcebergTypeColumn = effectiveSchemaVersion() == SchemaVersion.V1;
        String sql;
        if (hasIcebergTypeColumn) {
            sql = namespace.isPresent()
                    ? "SELECT table_namespace, table_name, iceberg_type FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ?"
                    : "SELECT table_namespace, table_name, iceberg_type FROM iceberg_tables WHERE catalog_name = ?";
        }
        else {
            sql = namespace.isPresent()
                    ? "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ?"
                    : "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = ?";
        }

        String errorMessage = namespace.map(ns -> "Failed to list tables from namespace: " + ns).orElse("Failed to list tables");
        return runQuery(errorMessage, connection -> {
            // Build as a map and convert to list for removing duplicate entries due to case difference
            Map<SchemaTableName, TableInfo> tables = new HashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, jdbcCatalog.name());
                if (namespace.isPresent()) {
                    statement.setString(2, namespace.get());
                }
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        String tableNamespace = resultSet.getString(1);
                        if (namespace.isEmpty() && !isTopLevelNamespace(tableNamespace)) {
                            continue;
                        }
                        String tableName = resultSet.getString(2);
                        ExtendedRelationType relationType;
                        if (hasIcebergTypeColumn) {
                            String icebergType = resultSet.getString(3);
                            if (icebergType == null || TABLE_RECORD_TYPE.equals(icebergType)) {
                                relationType = ExtendedRelationType.TABLE;
                            }
                            else if (VIEW_RECORD_TYPE.equals(icebergType)) {
                                relationType = ExtendedRelationType.OTHER_VIEW;
                            }
                            else {
                                continue;
                            }
                        }
                        else {
                            relationType = ExtendedRelationType.TABLE;
                        }
                        SchemaTableName schemaTableName = SchemaTableName.schemaTableName(tableNamespace, tableName);
                        if (relationType == ExtendedRelationType.OTHER_VIEW || !tables.containsKey(schemaTableName)) {
                            tables.put(schemaTableName, new TableInfo(schemaTableName, relationType));
                        }
                    }
                }
            }
            return ImmutableList.copyOf(tables.values());
        });
    }

    @Override
    public List<SchemaTableName> listIcebergTables(ConnectorSession session, List<String> filter)
    {
        boolean hasIcebergTypeColumn = effectiveSchemaVersion() == SchemaVersion.V1;
        String typePredicate = hasIcebergTypeColumn ? " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)" : "";

        if (filter.isEmpty()) {
            String sql = "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = ?" + typePredicate;
            return runQuery("Failed to list tables", connection -> {
                // Build as a set and convert to list for removing duplicate entries due to case difference
                Set<SchemaTableName> tables = new HashSet<>();
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, jdbcCatalog.name());
                    try (ResultSet resultSet = statement.executeQuery()) {
                        while (resultSet.next()) {
                            String tableNamespace = resultSet.getString(1);
                            if (!isTopLevelNamespace(tableNamespace)) {
                                continue;
                            }
                            tables.add(SchemaTableName.schemaTableName(tableNamespace, resultSet.getString(2)));
                        }
                    }
                }
                return ImmutableList.copyOf(tables);
            });
        }

        List<String> distinctNamespaces = ImmutableList.copyOf(ImmutableSet.copyOf(filter));
        return runQuery("Failed to list tables", connection -> {
            // Build as a set and convert to list for removing duplicate entries due to case difference
            Set<SchemaTableName> tables = new HashSet<>();
            for (List<String> batch : Lists.partition(distinctNamespaces, NAMESPACE_BATCH_SIZE)) {
                String sql;
                if (batch.size() == 1) {
                    sql = "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ?" + typePredicate;
                }
                else {
                    String placeholders = String.join(", ", Collections.nCopies(batch.size(), "?"));
                    sql = "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = ? AND table_namespace IN (" + placeholders + ")" + typePredicate;
                }
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, jdbcCatalog.name());
                    for (int i = 0; i < batch.size(); i++) {
                        statement.setString(i + 2, batch.get(i));
                    }
                    try (ResultSet resultSet = statement.executeQuery()) {
                        while (resultSet.next()) {
                            tables.add(SchemaTableName.schemaTableName(resultSet.getString(1), resultSet.getString(2)));
                        }
                    }
                }
            }
            return ImmutableList.copyOf(tables);
        });
    }

    @Override
    public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> namespace)
    {
        if (effectiveSchemaVersion() == SchemaVersion.V0) {
            return ImmutableList.of();
        }

        String sql = namespace.isPresent()
                ? "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ? AND iceberg_type = 'VIEW'"
                : "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = ? AND iceberg_type = 'VIEW'";
        String errorMessage = namespace.map(ns -> "Failed to list views from namespace: " + ns).orElse("Failed to list views");
        return runQuery(errorMessage, connection -> {
            Set<SchemaTableName> views = new HashSet<>();
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, jdbcCatalog.name());
                if (namespace.isPresent()) {
                    statement.setString(2, namespace.get());
                }
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        String tableNamespace = resultSet.getString(1);
                        if (namespace.isEmpty() && !isTopLevelNamespace(tableNamespace)) {
                            continue;
                        }
                        views.add(SchemaTableName.schemaTableName(tableNamespace, resultSet.getString(2)));
                    }
                }
            }
            return ImmutableList.copyOf(views);
        });
    }

    @Override
    public Optional<Iterator<RelationColumnsMetadata>> streamRelationColumns(
            ConnectorSession session,
            Optional<String> namespace,
            UnaryOperator<Set<SchemaTableName>> relationFilter,
            Predicate<SchemaTableName> isRedirected)
    {
        return Optional.empty();
    }

    @Override
    public Optional<Iterator<RelationCommentMetadata>> streamRelationComments(
            ConnectorSession session,
            Optional<String> namespace,
            UnaryOperator<Set<SchemaTableName>> relationFilter,
            Predicate<SchemaTableName> isRedirected)
    {
        return Optional.empty();
    }

    private SchemaVersion effectiveSchemaVersion()
    {
        SchemaVersion resolved = effectiveSchemaVersion;
        if (resolved != null) {
            return resolved;
        }

        boolean hasIcebergTypeColumn = runQuery(
                "Failed to inspect iceberg_tables schema",
                connection -> {
                    DatabaseMetaData metaData = connection.getMetaData();
                    String tableName = metaData.storesUpperCaseIdentifiers() ? "ICEBERG_TABLES" : "iceberg_tables";
                    String columnName = metaData.storesUpperCaseIdentifiers() ? "ICEBERG_TYPE" : "iceberg_type";
                    try (ResultSet columns = metaData.getColumns(null, null, tableName, columnName)) {
                        return columns.next();
                    }
                });
        resolved = hasIcebergTypeColumn ? SchemaVersion.V1 : SchemaVersion.V0;
        effectiveSchemaVersion = resolved;
        return resolved;
    }

    private <T> T runQuery(String errorMessage, ClientPool.Action<T, Connection, SQLException> action)
    {
        try {
            return clientPool.run(action);
        }
        catch (SQLException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, errorMessage, e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(ICEBERG_CATALOG_ERROR, errorMessage, e);
        }
    }

    private static boolean isTopLevelNamespace(String tableNamespace)
    {
        return tableNamespace != null && !tableNamespace.isEmpty() && !tableNamespace.contains(".");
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
    public void registerTable(ConnectorSession session, SchemaTableName tableName, TableMetadata tableMetadata)
    {
        // Using IcebergJdbcClient because JdbcCatalog.registerTable causes the below error.
        // "Cannot invoke "org.apache.iceberg.util.SerializableSupplier.get()" because "this.hadoopConf" is null"
        jdbcClient.createTable(tableName.getSchemaName(), tableName.getTableName(), tableMetadata.metadataFileLocation());
    }

    @Override
    public void unregisterTable(ConnectorSession session, SchemaTableName tableName)
    {
        if (!jdbcCatalog.dropTable(toIdentifier(tableName), false)) {
            throw new TableNotFoundException(tableName);
        }
    }

    @Override
    public void dropTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        BaseTable table = loadTable(session, schemaTableName);
        TableMetadata metadata = table.operations().current();

        jdbcCatalog.dropTable(toIdentifier(schemaTableName), false);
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
        Optional<String> metadataLocation = jdbcClient.getMetadataLocation(schemaTableName.getSchemaName(), schemaTableName.getTableName());
        if (!jdbcCatalog.dropTable(toIdentifier(schemaTableName), false)) {
            throw new TableNotFoundException(schemaTableName);
        }
        if (metadataLocation.isEmpty()) {
            throw new TrinoException(ICEBERG_INVALID_METADATA, format("Could not find metadata_location for table %s", schemaTableName));
        }
        String tableLocation = METADATA_SUFFIX_PATTERN.matcher(metadataLocation.get()).replaceFirst("");
        deleteTableDirectory(fileSystemFactory.create(session), schemaTableName, tableLocation);
        invalidateTableCache(schemaTableName);
    }

    @Override
    public void renameTable(ConnectorSession session, SchemaTableName from, SchemaTableName to)
    {
        try {
            jdbcCatalog.renameTable(toIdentifier(from), toIdentifier(to));
        }
        catch (RuntimeException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to rename table from %s to %s".formatted(from, to), e);
        }
        invalidateTableCache(from);
    }

    @Override
    public boolean supportsConcurrentMetadata()
    {
        return true;
    }

    @Override
    public BaseTable loadTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        TableMetadata metadata;
        try {
            metadata = uncheckedCacheGet(
                    tableMetadataCache,
                    schemaTableName,
                    () -> buildSchemaIndexes(loadIcebergTable(this, tableOperationsProvider, session, schemaTableName).operations().current()));
        }
        catch (UncheckedExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw e;
        }

        return getIcebergTableWithMetadata(this, tableOperationsProvider, session, schemaTableName, metadata);
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> tryGetColumnMetadata(ConnectorSession session, List<SchemaTableName> tables)
    {
        return ImmutableMap.of();
    }

    @Override
    public void updateViewComment(ConnectorSession session, SchemaTableName schemaViewName, Optional<String> comment)
    {
        View view = loadIcebergView(schemaViewName);
        UpdateViewProperties updateViewProperties = view.updateProperties();
        comment.ifPresentOrElse(
                value -> updateViewProperties.set(COMMENT, value),
                () -> updateViewProperties.remove(COMMENT));
        updateViewProperties.commit();
    }

    @Override
    public void updateViewColumnComment(ConnectorSession session, SchemaTableName schemaViewName, String columnName, Optional<String> comment)
    {
        View view = loadIcebergView(schemaViewName);

        ViewVersion current = view.currentVersion();
        Schema updatedSchema = IcebergUtil.updateColumnComment(view.schema(), columnName, comment.orElse(null));
        ReplaceViewVersion replaceViewVersion = view.replaceVersion()
                .withSchema(updatedSchema)
                .withDefaultCatalog(current.defaultCatalog())
                .withDefaultNamespace(current.defaultNamespace());
        for (ViewRepresentation representation : view.currentVersion().representations()) {
            if (representation instanceof SQLViewRepresentation sqlViewRepresentation) {
                replaceViewVersion.withQuery(sqlViewRepresentation.dialect(), sqlViewRepresentation.sql());
            }
        }

        replaceViewVersion.commit();
    }

    @Override
    public String defaultTableLocation(ConnectorSession session, SchemaTableName schemaTableName)
    {
        Namespace namespace = Namespace.of(schemaTableName.getSchemaName());
        String tableName = createNewTableName(schemaTableName.getTableName());

        Optional<String> databaseLocation = Optional.empty();
        if (jdbcCatalog.namespaceExists(namespace)) {
            databaseLocation = Optional.ofNullable(jdbcCatalog.loadNamespaceMetadata(namespace).get(LOCATION_PROPERTY));
        }

        String schemaLocation = databaseLocation.orElseGet(() ->
                appendPath(defaultWarehouseDir, schemaTableName.getSchemaName()));

        return appendPath(schemaLocation, tableName);
    }

    @Override
    public void setTablePrincipal(ConnectorSession session, SchemaTableName schemaTableName, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setTablePrincipal is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public void createView(ConnectorSession session, SchemaTableName schemaViewName, ConnectorViewDefinition definition, Map<String, Object> viewProperties, boolean replace)
    {
        if (schemaVersion == SchemaVersion.V0) {
            throw new TrinoException(NOT_SUPPORTED, "Schema version V0 does not support views");
        }

        ImmutableMap.Builder<String, String> properties = ImmutableMap.builder();
        definition.getOwner().ifPresent(owner -> properties.put(ICEBERG_VIEW_RUN_AS_OWNER, owner));
        definition.getComment().ifPresent(comment -> properties.put(COMMENT, comment));
        Schema schema = IcebergUtil.schemaFromViewColumns(typeManager, definition.getColumns());
        TableIdentifier viewIdentifier = toIdentifier(schemaViewName);
        String viewLocation;
        if (replace && jdbcCatalog.viewExists(viewIdentifier)) {
            viewLocation = loadIcebergView(schemaViewName).location();
        }
        else {
            viewLocation = IcebergViewProperties.getLocation(viewProperties)
                    .map(LocationUtil::stripTrailingSlash)
                    .orElseGet(() -> defaultTableLocation(session, schemaViewName));
        }
        ViewBuilder viewBuilder = jdbcCatalog.buildView(viewIdentifier)
                .withSchema(schema)
                .withQuery("trino", definition.getOriginalSql())
                .withDefaultNamespace(Namespace.of(schemaViewName.getSchemaName()))
                .withDefaultCatalog(definition.getCatalog().orElse(null))
                .withProperties(properties.buildOrThrow())
                .withLocation(viewLocation);

        if (replace) {
            viewBuilder.createOrReplace();
        }
        else {
            viewBuilder.create();
        }
    }

    @Override
    public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
    {
        jdbcCatalog.renameView(toIdentifier(source), toIdentifier(target));
    }

    @Override
    public void setViewPrincipal(ConnectorSession session, SchemaTableName schemaViewName, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setViewPrincipal is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public void dropView(ConnectorSession session, SchemaTableName schemaViewName)
    {
        jdbcCatalog.dropView(toIdentifier(schemaViewName));
    }

    @Override
    public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> namespace)
    {
        if (schemaVersion == SchemaVersion.V0) {
            // V0 doesn't support views
            return ImmutableMap.of();
        }

        String sql = namespace.isPresent()
                ? "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ? AND iceberg_type = 'VIEW'"
                : "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables WHERE catalog_name = ? AND iceberg_type = 'VIEW'";
        String errorMessage = namespace.map(ns -> "Failed to list views from namespace: " + ns).orElse("Failed to list views");
        Map<SchemaTableName, String> viewMetadataLocations = runQuery(errorMessage, connection -> {
            Map<SchemaTableName, String> locations = new HashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, jdbcCatalog.name());
                if (namespace.isPresent()) {
                    statement.setString(2, namespace.get());
                }
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        String tableNamespace = resultSet.getString(1);
                        if (namespace.isEmpty() && !isTopLevelNamespace(tableNamespace)) {
                            continue;
                        }
                        String tableName = resultSet.getString(2);
                        String metadataLocation = resultSet.getString(3);
                        if (metadataLocation == null) {
                            continue;
                        }
                        locations.put(SchemaTableName.schemaTableName(tableNamespace, tableName), metadataLocation);
                    }
                }
            }
            return ImmutableMap.copyOf(locations);
        });

        if (viewMetadataLocations.isEmpty()) {
            return ImmutableMap.of();
        }

        List<Callable<Optional<Map.Entry<SchemaTableName, ConnectorViewDefinition>>>> tasks = new ArrayList<>(viewMetadataLocations.size());
        viewMetadataLocations.forEach((schemaTableName, metadataLocation) -> tasks.add(() -> {
            try {
                return loadViewDefinition(session, schemaTableName, metadataLocation).map(definition -> Map.entry(schemaTableName, definition));
            }
            catch (TrinoException e) {
                if (e.getErrorCode().equals(ICEBERG_UNSUPPORTED_VIEW_DIALECT.toErrorCode())) {
                    LOG.debug(e, "Skip unsupported view dialect: %s", schemaTableName);
                    return Optional.empty();
                }
                throw e;
            }
        }));

        ImmutableMap.Builder<SchemaTableName, ConnectorViewDefinition> views = ImmutableMap.builder();
        try {
            for (Optional<Map.Entry<SchemaTableName, ConnectorViewDefinition>> result : processWithAdditionalThreads(tasks, metadataFetchingExecutor)) {
                result.ifPresent(entry -> views.put(entry.getKey(), entry.getValue()));
            }
        }
        catch (ExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw new RuntimeException(e.getCause());
        }
        return views.buildOrThrow();
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewIdentifier)
    {
        if (schemaVersion == SchemaVersion.V0) {
            // V0 doesn't support views
            return Optional.empty();
        }

        try {
            return loadViewDefinition(viewIdentifier);
        }
        catch (ViewNotFoundException e) {
            return Optional.empty();
        }
    }

    private Optional<ConnectorViewDefinition> loadViewDefinition(SchemaTableName viewIdentifier)
    {
        View view = loadIcebergView(viewIdentifier);

        SQLViewRepresentation sqlView = view.sqlFor("trino");
        if (!sqlView.dialect().equalsIgnoreCase("trino")) {
            throw new TrinoException(ICEBERG_UNSUPPORTED_VIEW_DIALECT, "Cannot read unsupported dialect '%s' for view '%s'".formatted(sqlView.dialect(), viewIdentifier));
        }
        return createViewDefinition(viewIdentifier, view.currentVersion(), view.schema(), view.properties());
    }

    private Optional<ConnectorViewDefinition> loadViewDefinition(ConnectorSession session, SchemaTableName viewIdentifier, String metadataLocation)
    {
        ViewMetadata viewMetadata;
        try {
            viewMetadata = ViewMetadataParser.read(fileIoFactory.create(fileSystemFactory.create(session), isUseFileSizeFromMetadata(session)), metadataLocation);
        }
        catch (NotFoundException e) {
            // View may have been dropped concurrently with listing
            return Optional.empty();
        }
        return createViewDefinition(viewIdentifier, viewMetadata.currentVersion(), viewMetadata.schema(), viewMetadata.properties());
    }

    private Optional<ConnectorViewDefinition> createViewDefinition(SchemaTableName viewIdentifier, ViewVersion currentVersion, Schema viewSchema, Map<String, String> properties)
    {
        List<SQLViewRepresentation> sqlRepresentations = currentVersion.representations().stream()
                .filter(SQLViewRepresentation.class::isInstance)
                .map(SQLViewRepresentation.class::cast)
                .collect(toImmutableList());
        SQLViewRepresentation sqlView = sqlRepresentations.stream()
                .filter(representation -> representation.dialect().equalsIgnoreCase("trino"))
                .findFirst()
                .orElseThrow(() -> {
                    String dialect = sqlRepresentations.stream().findFirst().map(SQLViewRepresentation::dialect).orElse("unknown");
                    return new TrinoException(ICEBERG_UNSUPPORTED_VIEW_DIALECT, "Cannot read unsupported dialect '%s' for view '%s'".formatted(dialect, viewIdentifier));
                });

        Optional<String> comment = Optional.ofNullable(properties.get(COMMENT));
        List<ConnectorViewDefinition.ViewColumn> viewColumns = IcebergUtil.viewColumnsFromSchema(typeManager, viewSchema);
        Optional<String> catalog = Optional.ofNullable(currentVersion.defaultCatalog());
        Optional<String> schema = Optional.empty();
        if (catalog.isPresent() && !currentVersion.defaultNamespace().isEmpty()) {
            schema = Optional.of(currentVersion.defaultNamespace().toString());
        }

        Optional<String> owner = Optional.ofNullable(properties.get(ICEBERG_VIEW_RUN_AS_OWNER));
        return Optional.of(new ConnectorViewDefinition(sqlView.sql(), catalog, schema, viewColumns, comment, owner, owner.isEmpty(), null));
    }

    private View loadIcebergView(SchemaTableName viewName)
    {
        try {
            return jdbcCatalog.loadView(toIdentifier(viewName));
        }
        catch (NoSuchViewException e) {
            throw new ViewNotFoundException(viewName);
        }
    }

    @Override
    public Map<String, Object> getViewProperties(ConnectorSession session, SchemaTableName viewName)
    {
        View view = loadIcebergView(viewName);
        return ImmutableMap.<String, Object>builder()
                .put(LOCATION_PROPERTY, view.location())
                .buildOrThrow();
    }

    @Override
    protected Optional<ConnectorMaterializedViewDefinition> doGetMaterializedView(ConnectorSession session, SchemaTableName schemaViewName)
    {
        return Optional.empty();
    }

    @Override
    public Optional<BaseTable> getMaterializedViewStorageTable(ConnectorSession session, SchemaTableName viewName)
    {
        throw new TrinoException(NOT_SUPPORTED, "The Iceberg JDBC catalog does not support materialized views");
    }

    @Override
    public void createMaterializedView(
            ConnectorSession session,
            SchemaTableName schemaViewName,
            ConnectorMaterializedViewDefinition definition,
            Map<String, Object> materializedViewProperties,
            boolean replace,
            boolean ignoreExisting)
    {
        throw new TrinoException(NOT_SUPPORTED, "createMaterializedView is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public void updateMaterializedViewComment(ConnectorSession session, SchemaTableName schemaViewName, Optional<String> comment)
    {
        throw new TrinoException(NOT_SUPPORTED, "updateMaterializedViewComment is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public void updateMaterializedViewColumnComment(ConnectorSession session, SchemaTableName schemaViewName, String columnName, Optional<String> comment)
    {
        throw new TrinoException(NOT_SUPPORTED, "updateMaterializedViewColumnComment is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public void dropMaterializedView(ConnectorSession session, SchemaTableName schemaViewName)
    {
        throw new TrinoException(NOT_SUPPORTED, "dropMaterializedView is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName schemaViewName)
    {
        return Optional.empty();
    }

    @Override
    public Map<String, Object> getMaterializedViewProperties(ConnectorSession session, SchemaTableName viewName, ConnectorMaterializedViewDefinition definition)
    {
        throw new TrinoException(NOT_SUPPORTED, "getMaterializedViewProperties is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public void renameMaterializedView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
    {
        throw new TrinoException(NOT_SUPPORTED, "renameMaterializedView is not supported for Iceberg JDBC catalogs");
    }

    @Override
    public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName, String hiveCatalogName)
    {
        return Optional.empty();
    }

    @Override
    protected void invalidateTableCache(SchemaTableName schemaTableName)
    {
        tableMetadataCache.invalidate(schemaTableName);
    }

    private static TableIdentifier toIdentifier(SchemaTableName table)
    {
        return TableIdentifier.of(table.getSchemaName(), table.getTableName());
    }
}
