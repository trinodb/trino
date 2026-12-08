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
package io.trino.plugin.iceberg.catalog.rest;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Splitter;
import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.airlift.log.Logger;
import io.jsonwebtoken.impl.DefaultJwtBuilder;
import io.jsonwebtoken.jackson.io.JacksonSerializer;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.metrics.MeasuredTrinoFileSystem;
import io.trino.metastore.TableInfo;
import io.trino.plugin.base.metrics.ApiCallStats;
import io.trino.plugin.iceberg.ColumnIdentity;
import io.trino.plugin.iceberg.IcebergFileSystemFactory;
import io.trino.plugin.iceberg.IcebergTableCredentials;
import io.trino.plugin.iceberg.IcebergUtil;
import io.trino.plugin.iceberg.IcebergViewProperties;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.Security;
import io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.SessionType;
import io.trino.plugin.iceberg.encryption.EncryptionManagerFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.type.TypeManager;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.SessionCatalog.SessionContext;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.rest.RESTSessionCatalog;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.view.ReplaceViewVersion;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.UpdateViewProperties;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewBuilder;
import org.apache.iceberg.view.ViewRepresentation;
import org.apache.iceberg.view.ViewVersion;

import java.io.IOException;
import java.util.Arrays;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.cache.CacheUtils.invalidateAllIf;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.filesystem.Locations.appendPath;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_CATALOG_ERROR;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_FILESYSTEM_ERROR;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_UNSUPPORTED_VIEW_DIALECT;
import static io.trino.plugin.iceberg.IcebergExceptions.translateMetadataException;
import static io.trino.plugin.iceberg.IcebergSchemaProperties.LOCATION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergSchemaProperties.SUPPORTED_SCHEMA_PROPERTIES;
import static io.trino.plugin.iceberg.IcebergUtil.isGcEnabled;
import static io.trino.plugin.iceberg.IcebergUtil.quotedTableName;
import static io.trino.plugin.iceberg.catalog.AbstractTrinoCatalog.ICEBERG_VIEW_RUN_AS_OWNER;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.SCHEMA_NOT_EMPTY;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static org.apache.iceberg.CatalogUtil.dropTableData;
import static org.apache.iceberg.view.ViewProperties.COMMENT;

public class TrinoRestCatalog
        implements TrinoCatalog
{
    private static final Logger log = Logger.get(TrinoRestCatalog.class);

    private static final int PER_QUERY_CACHE_SIZE = 1000;
    private static final String NAMESPACE_SEPARATOR = ".";

    private final IcebergFileSystemFactory fileSystemFactory;
    private final RESTSessionCatalog restSessionCatalog;
    private final CatalogName catalogName;
    private final TypeManager typeManager;
    private final Security security;
    private final SessionType sessionType;
    private final Map<String, String> credentials;
    private final boolean nestedNamespaceEnabled;
    private final String trinoVersion;
    private final boolean useUniqueTableLocation;
    private final boolean caseInsensitiveNameMatching;
    private final Cache<Namespace, Namespace> remoteNamespaceMappingCache;
    private final Cache<TableIdentifier, TableIdentifier> remoteTableMappingCache;
    private final Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceTableListingCache;
    private final Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceViewListingCache;
    private final boolean viewEndpointsEnabled;
    private final boolean serverAssignedTableLocationEnabled;
    private final EncryptionManagerFactory encryptionManagerFactory;

    private final Cache<SchemaTableName, BaseTable> tableCache = EvictableCacheBuilder.newBuilder()
            .maximumSize(PER_QUERY_CACHE_SIZE)
            .build();
    private final ApiCallStats apiCallStats = new ApiCallStats();
    private final ApiCallStats fileSystemStats = new ApiCallStats();

    public TrinoRestCatalog(
            IcebergFileSystemFactory fileSystemFactory,
            RESTSessionCatalog restSessionCatalog,
            CatalogName catalogName,
            Security security,
            SessionType sessionType,
            Map<String, String> credentials,
            boolean nestedNamespaceEnabled,
            String trinoVersion,
            TypeManager typeManager,
            boolean useUniqueTableLocation,
            boolean caseInsensitiveNameMatching,
            Cache<Namespace, Namespace> remoteNamespaceMappingCache,
            Cache<TableIdentifier, TableIdentifier> remoteTableMappingCache,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceTableListingCache,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceViewListingCache,
            boolean viewEndpointsEnabled,
            boolean serverAssignedTableLocationEnabled,
            EncryptionManagerFactory encryptionManagerFactory)
    {
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.restSessionCatalog = requireNonNull(restSessionCatalog, "restSessionCatalog is null");
        this.catalogName = requireNonNull(catalogName, "catalogName is null");
        this.security = requireNonNull(security, "security is null");
        this.sessionType = requireNonNull(sessionType, "sessionType is null");
        this.credentials = ImmutableMap.copyOf(requireNonNull(credentials, "credentials is null"));
        this.nestedNamespaceEnabled = nestedNamespaceEnabled;
        this.trinoVersion = requireNonNull(trinoVersion, "trinoVersion is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.useUniqueTableLocation = useUniqueTableLocation;
        this.caseInsensitiveNameMatching = caseInsensitiveNameMatching;
        this.remoteNamespaceMappingCache = requireNonNull(remoteNamespaceMappingCache, "remoteNamespaceMappingCache is null");
        this.remoteTableMappingCache = requireNonNull(remoteTableMappingCache, "remoteTableMappingCache is null");
        this.namespaceTableListingCache = requireNonNull(namespaceTableListingCache, "namespaceTableListingCache is null");
        this.namespaceViewListingCache = requireNonNull(namespaceViewListingCache, "namespaceViewListingCache is null");
        this.viewEndpointsEnabled = viewEndpointsEnabled;
        this.serverAssignedTableLocationEnabled = serverAssignedTableLocationEnabled;
        this.encryptionManagerFactory = requireNonNull(encryptionManagerFactory, "encryptionManagerFactory is null");
    }

    @Override
    public Optional<String> getNamespaceSeparator()
    {
        return Optional.of(NAMESPACE_SEPARATOR);
    }

    @Override
    public Metrics getMetrics()
    {
        return apiCallStats.toMetrics("metastore").mergeWith(fileSystemStats.toMetrics("filesystem.catalog"));
    }

    @Override
    public boolean namespaceExists(ConnectorSession session, String namespace)
    {
        try {
            SessionContext sessionContext = convert(session);
            Namespace remoteNamespace = toRemoteNamespace(session, toNamespace(namespace));
            return apiCallStats.measure("namespaceExists", () -> restSessionCatalog.namespaceExists(sessionContext, remoteNamespace));
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to check namespace '%s'".formatted(namespace), e);
        }
    }

    @Override
    public List<String> listNamespaces(ConnectorSession session)
    {
        SessionContext sessionContext = convert(session);
        if (nestedNamespaceEnabled) {
            return collectNamespaces(sessionContext, Namespace.empty());
        }
        try {
            return apiCallStats.measure("listNamespaces", () -> restSessionCatalog.listNamespaces(sessionContext)).stream()
                    .map(this::toSchemaName)
                    .collect(toImmutableList());
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list namespaces", e);
        }
    }

    private List<String> collectNamespaces(SessionContext sessionContext, Namespace parentNamespace)
    {
        try {
            return apiCallStats.measure("listNamespaces", () -> restSessionCatalog.listNamespaces(sessionContext, parentNamespace), NoSuchNamespaceException.class).stream()
                    .flatMap(childNamespace -> collectNamespaceIfExists(sessionContext, childNamespace).stream())
                    .collect(toImmutableList());
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list namespaces", e);
        }
    }

    private List<String> collectNamespaceIfExists(SessionContext sessionContext, Namespace namespace)
    {
        try {
            return Stream.concat(
                            Stream.of(namespace.toString()),
                            collectNamespaces(sessionContext, namespace).stream())
                    .collect(toImmutableList());
        }
        catch (NoSuchNamespaceException e) {
            return ImmutableList.of();
        }
    }

    @Override
    public void dropNamespace(ConnectorSession session, String namespace)
    {
        try {
            SessionContext sessionContext = convert(session);
            Namespace remoteNamespace = toRemoteNamespace(session, toNamespace(namespace));
            apiCallStats.measure("dropNamespace", () -> restSessionCatalog.dropNamespace(sessionContext, remoteNamespace), NoSuchNamespaceException.class);
        }
        catch (NoSuchNamespaceException e) {
            throw new SchemaNotFoundException(namespace);
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (NamespaceNotEmptyException e) {
            throw new TrinoException(SCHEMA_NOT_EMPTY, "Schema not empty: " + namespace, e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to drop namespace '%s'".formatted(namespace), e);
        }
        finally {
            if (caseInsensitiveNameMatching) {
                remoteNamespaceMappingCache.invalidate(toNamespace(namespace));
            }
            invalidateNamespaceListingCaches(namespace);
        }
    }

    @Override
    public Map<String, Object> loadNamespaceMetadata(ConnectorSession session, String namespace)
    {
        try {
            // Return immutable metadata as direct modifications will not be reflected on the namespace
            SessionContext sessionContext = convert(session);
            Namespace remoteNamespace = toRemoteNamespace(session, toNamespace(namespace));
            Map<String, String> namespaceMetadata = apiCallStats.measure(
                    "loadNamespaceMetadata",
                    () -> restSessionCatalog.loadNamespaceMetadata(sessionContext, remoteNamespace),
                    NoSuchNamespaceException.class);
            return namespaceMetadata.entrySet().stream()
                    .filter(property -> SUPPORTED_SCHEMA_PROPERTIES.contains(property.getKey()))
                    .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
        }
        catch (NoSuchNamespaceException e) {
            throw new SchemaNotFoundException(namespace);
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to load metadata for namespace '%s'".formatted(namespace), e);
        }
    }

    @Override
    public Optional<TrinoPrincipal> getNamespacePrincipal(ConnectorSession session, String namespace)
    {
        // the REST specification currently does not have a way of defining ownership
        return Optional.empty();
    }

    @Override
    public void createNamespace(ConnectorSession session, String namespace, Map<String, Object> properties, TrinoPrincipal owner)
    {
        try {
            SessionContext sessionContext = convert(session);
            apiCallStats.measure("createNamespace", () -> restSessionCatalog.createNamespace(
                    sessionContext,
                    toNamespace(namespace),
                    Maps.transformValues(properties, property -> {
                        if (property instanceof String stringProperty) {
                            return stringProperty;
                        }
                        throw new TrinoException(NOT_SUPPORTED, "Non-string properties are not support for Iceberg REST catalog");
                    })));
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to create namespace '%s'".formatted(namespace), e);
        }
    }

    @Override
    public void setNamespacePrincipal(ConnectorSession session, String namespace, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setNamespacePrincipal is not supported for Iceberg REST catalog");
    }

    @Override
    public void renameNamespace(ConnectorSession session, String source, String target)
    {
        throw new TrinoException(NOT_SUPPORTED, "renameNamespace is not supported for Iceberg REST catalog");
    }

    @Override
    public List<TableInfo> listTables(ConnectorSession session, Optional<String> namespace)
    {
        SessionContext sessionContext = convert(session);
        List<Namespace> namespaces = listNamespaces(session, namespace);

        ImmutableList.Builder<TableInfo> tables = ImmutableList.builder();
        for (Namespace restNamespace : namespaces) {
            Namespace remoteNamespace = toRemoteNamespace(session, restNamespace);
            listTableIdentifiers(restNamespace, () -> {
                try {
                    return apiCallStats.measure("listTables", () -> restSessionCatalog.listTables(sessionContext, remoteNamespace), NoSuchNamespaceException.class);
                }
                catch (RESTException e) {
                    throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list tables", e);
                }
            }).stream()
                    .map(id -> new TableInfo(SchemaTableName.schemaTableName(toSchemaName(id.namespace()), id.name()), TableInfo.ExtendedRelationType.TABLE))
                    .forEach(tables::add);
            if (viewEndpointsEnabled) {
                listTableIdentifiers(restNamespace, () -> {
                    try {
                        return apiCallStats.measure("listViews", () -> restSessionCatalog.listViews(sessionContext, remoteNamespace), NoSuchNamespaceException.class);
                    }
                    catch (RESTException e) {
                        throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list views", e);
                    }
                }).stream()
                        .map(id -> new TableInfo(SchemaTableName.schemaTableName(toSchemaName(id.namespace()), id.name()), TableInfo.ExtendedRelationType.OTHER_VIEW))
                        .forEach(tables::add);
            }
        }
        return tables.build();
    }

    @Override
    public List<SchemaTableName> listIcebergTables(ConnectorSession session, List<String> filter)
    {
        SessionContext sessionContext = convert(session);
        List<Namespace> namespaces = filter.isEmpty()
                ? listNamespaces(session).stream().map(this::toNamespace).collect(toImmutableList())
                : filter.stream().map(this::toNamespace).collect(toImmutableList());

        ImmutableList.Builder<SchemaTableName> tables = ImmutableList.builder();
        for (Namespace restNamespace : namespaces) {
            Namespace remoteNamespace = toRemoteNamespace(session, restNamespace);
            listTableIdentifiers(restNamespace, () -> {
                try {
                    return apiCallStats.measure("listTables", () -> restSessionCatalog.listTables(sessionContext, remoteNamespace), NoSuchNamespaceException.class);
                }
                catch (RESTException e) {
                    throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list tables", e);
                }
            }).stream()
                    .map(id -> SchemaTableName.schemaTableName(toSchemaName(id.namespace()), id.name()))
                    .forEach(tables::add);
        }
        return tables.build();
    }

    @Override
    public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> namespace)
    {
        if (!viewEndpointsEnabled) {
            return ImmutableList.of();
        }

        SessionContext sessionContext = convert(session);
        List<Namespace> namespaces = listNamespaces(session, namespace);

        ImmutableList.Builder<SchemaTableName> viewNames = ImmutableList.builder();
        for (Namespace restNamespace : namespaces) {
            Namespace remoteNamespace = toRemoteNamespace(session, restNamespace);
            listTableIdentifiers(restNamespace, () -> {
                try {
                    return apiCallStats.measure("listViews", () -> restSessionCatalog.listViews(sessionContext, remoteNamespace), NoSuchNamespaceException.class);
                }
                catch (RESTException e) {
                    throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list views", e);
                }
            }).stream()
                    .map(id -> SchemaTableName.schemaTableName(id.namespace().toString(), id.name()))
                    .forEach(viewNames::add);
        }
        return viewNames.build();
    }

    private static List<TableIdentifier> listTableIdentifiers(Namespace restNamespace, Supplier<List<TableIdentifier>> tableIdentifiersProvider)
    {
        try {
            return tableIdentifiersProvider.get();
        }
        catch (NoSuchNamespaceException e) {
            // Namespace may have been deleted during listing
        }
        catch (ForbiddenException e) {
            log.debug(e, "Failed to list tables from %s namespace because of insufficient permissions", restNamespace);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, format("Failed to list tables from namespace: %s", restNamespace), e);
        }
        return ImmutableList.of();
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
        try {
            Catalog.TableBuilder tableBuilder = restSessionCatalog.buildTable(convert(session), toRemoteTable(session, schemaTableName, true), schema)
                    .withPartitionSpec(partitionSpec)
                    .withSortOrder(sortOrder)
                    .withProperties(properties);
            if (location.isEmpty()) {
                // TODO Replace with createTransaction once S3 Tables supports stage-create option
                return apiCallStats.measure("createTable", () -> tableBuilder.create().newTransaction());
            }
            return apiCallStats.measure("createTable", () -> tableBuilder.withLocation(location.get()).createTransaction());
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to create transaction", e);
        }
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
        try {
            Catalog.TableBuilder tableBuilder = restSessionCatalog.buildTable(convert(session), toRemoteTable(session, schemaTableName, true), schema)
                    .withPartitionSpec(partitionSpec)
                    .withSortOrder(sortOrder)
                    .withLocation(location)
                    .withProperties(properties);
            return apiCallStats.measure("createOrReplaceTable", tableBuilder::createOrReplaceTransaction);
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to create transaction", e);
        }
    }

    @Override
    public void registerTable(ConnectorSession session, SchemaTableName tableName, TableMetadata tableMetadata)
    {
        SessionContext sessionContext = convert(session);
        TableIdentifier tableIdentifier = TableIdentifier.of(toRemoteNamespace(session, toNamespace(tableName.getSchemaName())), tableName.getTableName());
        try {
            apiCallStats.measure("registerTable", () -> restSessionCatalog.registerTable(sessionContext, tableIdentifier, tableMetadata.metadataFileLocation()));
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to register table '%s'".formatted(tableName.getTableName()), e);
        }
        finally {
            invalidateNamespaceTableListingCache(tableName);
        }
    }

    @Override
    public void unregisterTable(ConnectorSession session, SchemaTableName tableName)
    {
        try {
            SessionContext sessionContext = convert(session);
            TableIdentifier remoteTable = toRemoteTable(session, tableName, true);
            if (!apiCallStats.measure("dropTable", () -> restSessionCatalog.dropTable(sessionContext, remoteTable))) {
                throw new TableNotFoundException(tableName);
            }
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to unregister table '%s'".formatted(tableName.getTableName()), e);
        }
        finally {
            invalidateTableCache(tableName);
            invalidateTableMappingCache(tableName);
            invalidateNamespaceTableListingCache(tableName);
        }
    }

    @Override
    public void dropTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        try {
            if (security == Security.GOOGLE) {
                purgeBigLakeTable(session, schemaTableName);
            }
            else {
                purgeTable(session, schemaTableName);
            }
        }
        finally {
            invalidateTableCache(schemaTableName);
            invalidateTableMappingCache(schemaTableName);
            invalidateNamespaceTableListingCache(schemaTableName);
        }
    }

    private void purgeBigLakeTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        BaseTable table = loadTable(session, schemaTableName);
        TableMetadata metadata = table.operations().current();
        unregisterTable(session, schemaTableName);
        try {
            // Explicitly remove data like TrinoGlueCatalog.dropTable since BigLake doesn't delete its data and metadata
            dropTableData(table.io(), metadata);
        }
        catch (RuntimeException e) {
            // If the snapshot file is not found, an exception will be thrown by the dropTableData function.
            // So log the exception and continue with deleting the table location
            log.warn(e, "Failed to delete table data referenced by metadata");
        }
        if (isGcEnabled(metadata)) {
            deleteTableDirectory(new MeasuredTrinoFileSystem(fileSystemFactory.create(session.getIdentity(), IcebergTableCredentials.forFileIO(table.io())), fileSystemStats), schemaTableName, table.location());
        }
    }

    private static void deleteTableDirectory(TrinoFileSystem fileSystem, SchemaTableName schemaTableName, String tableLocation)
    {
        try {
            fileSystem.deleteDirectory(Location.of(tableLocation));
        }
        catch (IOException e) {
            throw new TrinoException(ICEBERG_FILESYSTEM_ERROR, format("Failed to delete directory %s of the table %s", tableLocation, schemaTableName), e);
        }
    }

    private void purgeTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        try {
            SessionContext sessionContext = convert(session);
            TableIdentifier remoteTable = toRemoteTable(session, schemaTableName, true);
            if (!apiCallStats.measure("purgeTable", () -> restSessionCatalog.purgeTable(sessionContext, remoteTable))) {
                throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to drop table '%s'".formatted(schemaTableName));
            }
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to drop table '%s'".formatted(schemaTableName.getTableName()), e);
        }
    }

    @Override
    public void dropCorruptedTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        // Since it is currently not possible to obtain the table location, even if we drop the table from the metastore,
        // it is still impossible to delete the table location.
        throw new TrinoException(NOT_SUPPORTED, "Cannot drop corrupted table %s from Iceberg REST catalog".formatted(schemaTableName));
    }

    @Override
    public void renameTable(ConnectorSession session, SchemaTableName from, SchemaTableName to)
    {
        try {
            SessionContext sessionContext = convert(session);
            TableIdentifier remoteFrom = toRemoteTable(session, from, true);
            TableIdentifier remoteTo = toRemoteTable(session, to, true);
            apiCallStats.measure("renameTable", () -> restSessionCatalog.renameTable(sessionContext, remoteFrom, remoteTo));
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, format("Failed to rename table %s to %s", from, to), e);
        }
        finally {
            invalidateTableCache(from);
            invalidateTableMappingCache(from);
            invalidateNamespaceTableListingCache(from);
            invalidateNamespaceTableListingCache(to);
        }
    }

    @Override
    public BaseTable loadTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        try {
            return uncheckedCacheGet(
                    tableCache,
                    schemaTableName,
                    () -> {
                        SessionContext sessionContext = convert(session);
                        TableIdentifier remoteIdentifier = toRemoteObject(session, schemaTableName);
                        BaseTable baseTable;
                        try {
                            baseTable = (BaseTable) apiCallStats.measure(
                                    "loadTable",
                                    () -> restSessionCatalog.loadTable(sessionContext, remoteIdentifier),
                                    NoSuchTableException.class);
                        }
                        catch (RESTException e) {
                            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to load table '%s'".formatted(schemaTableName.getTableName()), e);
                        }
                        // Creating a new base table is necessary to adhere to Trino's expectations for quoted table names
                        return withEncryptionManager(
                                new BaseTable(baseTable.operations(), quotedTableName(schemaTableName), baseTable.reporter()));
                    });
        }
        catch (UncheckedExecutionException e) {
            if (e.getCause() instanceof NoSuchTableException) {
                throw new TableNotFoundException(schemaTableName, e.getCause());
            }
            throw translateMetadataException(e.getCause(), schemaTableName.toString());
        }
    }

    // REST-path analog of AbstractIcebergTableOperations.updateEncryptionManager.
    // If a table declares encryption keys (table-level encryption), its io() must be
    // wrapped in EncryptingFileIO.combine(...), otherwise manifests and data files are
    // read as plaintext and fail to decrypt. The manager is re-created from the current
    // metadata on every refresh/commit (same semantics as
    // AbstractIcebergTableOperations.updateEncryptionManager): the tableCache has no TTL,
    // and without this a re-key within the cache lifetime would keep being read with
    // the stale keys.
    private BaseTable withEncryptionManager(BaseTable table)
    {
        TableOperations delegate = table.operations();
        EncryptionState initialState = encryptionState(delegate.io(), delegate.current());
        if (!(initialState.encryptionManager() instanceof PlaintextEncryptionManager)) {
            log.debug("Wrapping table %s with EncryptingFileIO (encryption keys: %d)", table.name(), initialState.encryptionKeys().size());
        }
        AtomicReference<EncryptionState> stateRef = new AtomicReference<>(initialState);
        Runnable updateEncryptionManager = () -> stateRef.updateAndGet(current -> {
            TableMetadata metadata = delegate.current();
            if (current.properties().equals(metadata.properties()) && current.encryptionKeys().equals(metadata.encryptionKeys())) {
                return current;
            }
            return encryptionState(delegate.io(), metadata);
        });
        TableOperations operations = new TableOperations()
        {
            @Override
            public TableMetadata current()
            {
                return delegate.current();
            }

            @Override
            public TableMetadata refresh()
            {
                TableMetadata refreshed = delegate.refresh();
                updateEncryptionManager.run();
                return refreshed;
            }

            @Override
            public void commit(TableMetadata base, TableMetadata metadata)
            {
                delegate.commit(base, metadata);
                updateEncryptionManager.run();
            }

            @Override
            public FileIO io()
            {
                return stateRef.get().effectiveFileIo();
            }

            @Override
            public EncryptionManager encryption()
            {
                return stateRef.get().encryptionManager();
            }

            @Override
            public String metadataFileLocation(String fileName)
            {
                return delegate.metadataFileLocation(fileName);
            }

            @Override
            public LocationProvider locationProvider()
            {
                return delegate.locationProvider();
            }
        };
        return new BaseTable(operations, table.name(), table.reporter());
    }

    private EncryptionState encryptionState(FileIO plainFileIo, TableMetadata metadata)
    {
        EncryptionManager encryptionManager = encryptionManagerFactory.create(metadata.encryptionKeys(), metadata.properties());
        FileIO effectiveFileIo = (encryptionManager instanceof PlaintextEncryptionManager)
                ? plainFileIo
                : EncryptingFileIO.combine(plainFileIo, encryptionManager);
        return new EncryptionState(metadata.properties(), metadata.encryptionKeys(), encryptionManager, effectiveFileIo);
    }

    private record EncryptionState(
            Map<String, String> properties,
            List<EncryptedKey> encryptionKeys,
            EncryptionManager encryptionManager,
            FileIO effectiveFileIo) {}

    private TableIdentifier toRemoteObject(ConnectorSession session, SchemaTableName schemaTableName)
    {
        TableIdentifier tableIdentifier = toIdentifier(schemaTableName);
        return toRemoteTableIfExists(session, tableIdentifier, false)
                .orElseGet(() -> toRemoteViewIfExists(session, tableIdentifier, false)
                        .orElseGet(() -> toRemoteIdentifier(session, tableIdentifier)));
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> tryGetColumnMetadata(ConnectorSession session, List<SchemaTableName> tables)
    {
        return ImmutableMap.of();
    }

    @Override
    public void updateTableComment(ConnectorSession session, SchemaTableName schemaTableName, Optional<String> comment)
    {
        Table icebergTable;
        try {
            SessionContext sessionContext = convert(session);
            TableIdentifier remoteTable = toRemoteTable(session, schemaTableName, true);
            icebergTable = apiCallStats.measure("loadTable", () -> restSessionCatalog.loadTable(sessionContext, remoteTable), NoSuchTableException.class);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to load table '%s'".formatted(schemaTableName.getTableName()), e);
        }
        try {
            if (comment.isEmpty()) {
                icebergTable.updateProperties().remove(TABLE_COMMENT).commit();
            }
            else {
                icebergTable.updateProperties().set(TABLE_COMMENT, comment.get()).commit();
            }
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        finally {
            invalidateTableCache(schemaTableName);
        }
    }

    @Override
    public String defaultTableLocation(ConnectorSession session, SchemaTableName schemaTableName)
    {
        if (serverAssignedTableLocationEnabled) {
            return null;
        }

        String tableName = createLocationForTable(schemaTableName.getTableName());

        Map<String, Object> properties = loadNamespaceMetadata(session, schemaTableName.getSchemaName());
        String databaseLocation = (String) properties.get(LOCATION_PROPERTY);
        if (databaseLocation == null) {
            // Iceberg REST catalog doesn't require location property.
            // S3 Tables doesn't return the property.
            return null;
        }

        return appendPath(databaseLocation, tableName);
    }

    private String createLocationForTable(String baseTableName)
    {
        String tableName = baseTableName;
        if (useUniqueTableLocation) {
            tableName += "-" + randomUUID().toString().replace("-", "");
        }
        return tableName;
    }

    @Override
    public void setTablePrincipal(ConnectorSession session, SchemaTableName schemaTableName, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setTablePrincipal is not supported for Iceberg REST catalog");
    }

    @Override
    public void createView(ConnectorSession session, SchemaTableName schemaViewName, ConnectorViewDefinition definition, Map<String, Object> viewProperties, boolean replace)
    {
        if (!viewEndpointsEnabled) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot create views when iceberg.rest-catalog.view-endpoints-enabled is disabled");
        }

        ImmutableMap.Builder<String, String> properties = ImmutableMap.builder();
        definition.getOwner().ifPresent(owner -> properties.put(ICEBERG_VIEW_RUN_AS_OWNER, owner));
        definition.getComment().ifPresent(comment -> properties.put(COMMENT, comment));
        Schema schema = IcebergUtil.schemaFromViewColumns(typeManager, definition.getColumns());
        ViewBuilder viewBuilder = restSessionCatalog.buildView(convert(session), toRemoteView(session, schemaViewName, true));
        Optional<String> locationProperty = IcebergViewProperties.getLocation(viewProperties);
        String viewLocation = locationProperty.map(LocationUtil::stripTrailingSlash).orElse(defaultTableLocation(session, schemaViewName));
        if (replace) {
            Optional<View> view = getIcebergView(session, schemaViewName, true);
            if (view.isPresent()) {
                viewLocation = view.get().location();
                if (locationProperty.isPresent() && !viewLocation.equals(locationProperty.get())) {
                    throw new TrinoException(ICEBERG_CATALOG_ERROR, "Cannot change location of existing view '%s'".formatted(schemaViewName));
                }
            }
        }
        viewBuilder = viewBuilder.withSchema(schema)
                .withQuery("trino", definition.getOriginalSql())
                .withDefaultNamespace(toRemoteNamespace(session, toNamespace(schemaViewName.getSchemaName())))
                .withDefaultCatalog(definition.getCatalog().orElse(null))
                .withProperties(properties.buildOrThrow())
                .withLocation(viewLocation);
        try {
            if (replace) {
                apiCallStats.measure("createOrReplaceView", viewBuilder::createOrReplace);
            }
            else {
                apiCallStats.measure("createView", viewBuilder::create);
            }
        }
        catch (UnsupportedOperationException e) {
            throw new TrinoException(NOT_SUPPORTED, "Iceberg REST catalog server does not support creating or replacing views: " + e.getMessage(), e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to create view '%s'".formatted(schemaViewName.getTableName()), e);
        }
    }

    @Override
    public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
    {
        try {
            SessionContext sessionContext = convert(session);
            TableIdentifier remoteSource = toRemoteView(session, source, true);
            TableIdentifier remoteTarget = toRemoteView(session, target, true);
            apiCallStats.measure("renameView", () -> restSessionCatalog.renameView(sessionContext, remoteSource, remoteTarget));
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to rename view '%s' to '%s'".formatted(source, target), e);
        }
        finally {
            invalidateTableMappingCache(source);
            invalidateNamespaceViewListingCache(source);
            invalidateNamespaceViewListingCache(target);
        }
    }

    @Override
    public void setViewPrincipal(ConnectorSession session, SchemaTableName schemaViewName, TrinoPrincipal principal)
    {
        throw new TrinoException(NOT_SUPPORTED, "setViewPrincipal is not supported for Iceberg REST catalog");
    }

    @Override
    public void dropView(ConnectorSession session, SchemaTableName schemaViewName)
    {
        try {
            SessionContext sessionContext = convert(session);
            TableIdentifier remoteView = toRemoteView(session, schemaViewName, true);
            apiCallStats.measure("dropView", () -> restSessionCatalog.dropView(sessionContext, remoteView));
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to drop view '%s'".formatted(schemaViewName.getTableName()), e);
        }
        finally {
            invalidateTableMappingCache(schemaViewName);
            invalidateNamespaceViewListingCache(schemaViewName);
        }
    }

    @Override
    public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> namespace)
    {
        SessionContext sessionContext = convert(session);
        ImmutableMap.Builder<SchemaTableName, ConnectorViewDefinition> views = ImmutableMap.builder();
        for (Namespace restNamespace : listNamespaces(session, namespace)) {
            List<TableIdentifier> restViews;
            try {
                Namespace remoteNamespace = toRemoteNamespace(session, restNamespace);
                restViews = apiCallStats.measure("listViews", () -> restSessionCatalog.listViews(sessionContext, remoteNamespace), NoSuchNamespaceException.class);
            }
            catch (NoSuchNamespaceException e) {
                continue;
            }
            catch (RESTException e) {
                throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list views", e);
            }
            for (TableIdentifier restView : restViews) {
                SchemaTableName schemaTableName = SchemaTableName.schemaTableName(restView.namespace().toString(), restView.name());
                try {
                    getView(session, schemaTableName).ifPresent(view -> views.put(schemaTableName, view));
                }
                catch (TrinoException e) {
                    if (e.getErrorCode().equals(ICEBERG_UNSUPPORTED_VIEW_DIALECT.toErrorCode())) {
                        log.debug(e, "Skip unsupported view dialect: %s", schemaTableName);
                        continue;
                    }
                    throw e;
                }
            }
        }

        return views.buildOrThrow();
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
    {
        return getIcebergView(session, viewName, false).flatMap(view -> {
            SQLViewRepresentation sqlView = view.sqlFor("trino");
            if (!sqlView.dialect().equalsIgnoreCase("trino")) {
                throw new TrinoException(ICEBERG_UNSUPPORTED_VIEW_DIALECT, "Cannot read unsupported dialect '%s' for view '%s'".formatted(sqlView.dialect(), viewName));
            }

            Optional<String> comment = Optional.ofNullable(view.properties().get(COMMENT));
            List<ConnectorViewDefinition.ViewColumn> viewColumns = IcebergUtil.viewColumnsFromSchema(typeManager, view.schema());
            ViewVersion currentVersion = view.currentVersion();
            Optional<String> catalog = Optional.ofNullable(currentVersion.defaultCatalog());
            Optional<String> schema = Optional.empty();
            if (catalog.isPresent() && !currentVersion.defaultNamespace().isEmpty()) {
                schema = Optional.of(currentVersion.defaultNamespace().toString());
            }

            Optional<String> owner = Optional.ofNullable(view.properties().get(ICEBERG_VIEW_RUN_AS_OWNER));
            return Optional.of(new ConnectorViewDefinition(sqlView.sql(), catalog, schema, viewColumns, comment, owner, owner.isEmpty(), null));
        });
    }

    @Override
    public Map<String, Object> getViewProperties(ConnectorSession session, SchemaTableName viewName)
    {
        ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
        getIcebergView(session, viewName, false).ifPresent(view -> {
            properties.put(LOCATION_PROPERTY, view.location());
        });
        return properties.buildOrThrow();
    }

    @VisibleForTesting
    protected Optional<View> getIcebergView(ConnectorSession session, SchemaTableName viewName, boolean getCached)
    {
        if (!viewEndpointsEnabled) {
            return Optional.empty();
        }

        try {
            SessionContext sessionContext = convert(session);
            TableIdentifier remoteView = toRemoteView(session, viewName, getCached);
            return Optional.of(apiCallStats.measure("loadView", () -> restSessionCatalog.loadView(sessionContext, remoteView), NoSuchViewException.class));
        }
        catch (NoSuchViewException e) {
            return Optional.empty();
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to load view '%s'".formatted(viewName.getTableName()), e);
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
        throw new TrinoException(NOT_SUPPORTED, "createMaterializedView is not supported for Iceberg REST catalog");
    }

    @Override
    public void updateMaterializedViewComment(ConnectorSession session, SchemaTableName schemaViewName, Optional<String> comment)
    {
        throw new TrinoException(NOT_SUPPORTED, "updateMaterializedViewComment is not supported for Iceberg REST catalog");
    }

    @Override
    public void updateMaterializedViewColumnComment(ConnectorSession session, SchemaTableName schemaViewName, String columnName, Optional<String> comment)
    {
        throw new TrinoException(NOT_SUPPORTED, "updateMaterializedViewColumnComment is not supported for Iceberg REST catalog");
    }

    @Override
    public void dropMaterializedView(ConnectorSession session, SchemaTableName viewName)
    {
        throw new TrinoException(NOT_SUPPORTED, "dropMaterializedView is not supported for Iceberg REST catalog");
    }

    @Override
    public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName)
    {
        return Optional.empty();
    }

    @Override
    public Map<String, Object> getMaterializedViewProperties(ConnectorSession session, SchemaTableName viewName, ConnectorMaterializedViewDefinition definition)
    {
        throw new TrinoException(NOT_SUPPORTED, "The Iceberg REST catalog does not support materialized views");
    }

    @Override
    public Optional<BaseTable> getMaterializedViewStorageTable(ConnectorSession session, SchemaTableName viewName)
    {
        throw new TrinoException(NOT_SUPPORTED, "The Iceberg REST catalog does not support materialized views");
    }

    @Override
    public void renameMaterializedView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
    {
        throw new TrinoException(NOT_SUPPORTED, "renameMaterializedView is not supported for Iceberg REST catalog");
    }

    @Override
    public void updateColumnComment(ConnectorSession session, SchemaTableName schemaTableName, ColumnIdentity columnIdentity, Optional<String> comment)
    {
        try {
            loadTable(session, schemaTableName).updateSchema()
                    .updateColumnDoc(columnIdentity.getName(), comment.orElse(null))
                    .commit();
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
    }

    @Override
    public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName, String hiveCatalogName)
    {
        return Optional.empty();
    }

    @Override
    public void updateViewComment(ConnectorSession session, SchemaTableName schemaViewName, Optional<String> comment)
    {
        View view = getIcebergView(session, schemaViewName, true).orElseThrow(() -> new ViewNotFoundException(schemaViewName));
        UpdateViewProperties updateViewProperties = view.updateProperties();
        comment.ifPresentOrElse(
                value -> updateViewProperties.set(COMMENT, value),
                () -> updateViewProperties.remove(COMMENT));
        try {
            updateViewProperties.commit();
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
    }

    @Override
    public void updateViewColumnComment(ConnectorSession session, SchemaTableName schemaViewName, String columnName, Optional<String> comment)
    {
        View view = getIcebergView(session, schemaViewName, true)
                .orElseThrow(() -> new ViewNotFoundException(schemaViewName));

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

        try {
            replaceViewVersion.commit();
        }
        catch (UnsupportedOperationException e) {
            throw unsupportedOperation(e);
        }
    }

    private static TrinoException unsupportedOperation(UnsupportedOperationException cause)
    {
        return new TrinoException(NOT_SUPPORTED, "Iceberg REST catalog server does not support this operation: " + cause.getMessage(), cause);
    }

    private SessionCatalog.SessionContext convert(ConnectorSession session)
    {
        return switch (sessionType) {
            case NONE -> new SessionContext(randomUUID().toString(), null, credentials, ImmutableMap.of(), new RestSessionIdentity(session.getIdentity(), fileSystemStats));
            case USER -> {
                String sessionId = format("%s-%s-%s", session.getUser(), session.getQueryId(), session.getSource().orElse("default"));

                Map<String, String> properties = ImmutableMap.of(
                        "user", session.getUser(),
                        "source", session.getSource().orElse(""),
                        "trinoCatalog", catalogName.toString(),
                        "trinoVersion", trinoVersion);

                Map<String, Object> claims = ImmutableMap.<String, Object>builder()
                        .putAll(properties)
                        .buildOrThrow();

                String subjectJwt = new DefaultJwtBuilder()
                        .subject(session.getUser())
                        .issuer(trinoVersion)
                        .issuedAt(new Date())
                        .claims(claims)
                        .json(new JacksonSerializer<>())
                        .compact();

                Map<String, String> credentials = ImmutableMap.<String, String>builder()
                        .putAll(session.getIdentity().getExtraCredentials())
                        .put(OAuth2Properties.JWT_TOKEN_TYPE, subjectJwt)
                        .buildOrThrow();

                yield new SessionCatalog.SessionContext(sessionId, session.getUser(), credentials, properties, new RestSessionIdentity(session.getIdentity(), fileSystemStats));
            }
        };
    }

    private void invalidateTableCache(SchemaTableName schemaTableName)
    {
        tableCache.invalidate(schemaTableName);
    }

    private void invalidateTableMappingCache(SchemaTableName schemaTableName)
    {
        if (caseInsensitiveNameMatching) {
            remoteTableMappingCache.invalidate(toIdentifier(schemaTableName));
        }
    }

    private void invalidateNamespaceTableListingCache(SchemaTableName schemaTableName)
    {
        namespaceTableListingCache.ifPresent(cache -> invalidateNamespaceEntries(cache, toNamespace(schemaTableName.getSchemaName())));
    }

    private void invalidateNamespaceViewListingCache(SchemaTableName schemaViewName)
    {
        namespaceViewListingCache.ifPresent(cache -> invalidateNamespaceEntries(cache, toNamespace(schemaViewName.getSchemaName())));
    }

    private void invalidateNamespaceListingCaches(String namespace)
    {
        Namespace trinoNamespace = toNamespace(namespace);
        namespaceTableListingCache.ifPresent(cache -> invalidateNamespaceEntries(cache, trinoNamespace));
        namespaceViewListingCache.ifPresent(cache -> invalidateNamespaceEntries(cache, trinoNamespace));
    }

    private static void invalidateNamespaceEntries(Cache<NamespaceListingKey, List<TableIdentifier>> cache, Namespace namespace)
    {
        // Entries are keyed by the remote namespace, which keeps the REST server's casing, while DDL
        // carries the lowercased Trino name. A mutation is visible to every caller, so under
        // sessionType=USER this evicts all users' entries for the namespace.
        Namespace trinoNamespace = toTrinoNamespace(namespace);
        invalidateAllIf(cache, key -> toTrinoNamespace(key.namespace()).equals(trinoNamespace));
    }

    private Namespace toNamespace(String schemaName)
    {
        if (!nestedNamespaceEnabled && schemaName.contains(NAMESPACE_SEPARATOR)) {
            throw new TrinoException(NOT_SUPPORTED, "Nested namespace is not enabled for this catalog");
        }
        return Namespace.of(Splitter.on(NAMESPACE_SEPARATOR).omitEmptyStrings().trimResults().splitToList(schemaName).toArray(new String[0]));
    }

    private String toSchemaName(Namespace namespace)
    {
        if (!nestedNamespaceEnabled && namespace.length() != 1) {
            throw new TrinoException(NOT_SUPPORTED, "Nested namespace is not enabled for this catalog");
        }
        return String.join(NAMESPACE_SEPARATOR, namespace.levels());
    }

    private TableIdentifier toIdentifier(SchemaTableName schemaTableName)
    {
        return TableIdentifier.of(toNamespace(schemaTableName.getSchemaName()), schemaTableName.getTableName());
    }

    private List<Namespace> listNamespaces(ConnectorSession session, Optional<String> namespace)
    {
        if (namespace.isEmpty()) {
            return listNamespaces(session).stream()
                    .map(this::toNamespace)
                    .collect(toImmutableList());
        }

        return ImmutableList.of(toNamespace(namespace.get()));
    }

    private TableIdentifier toRemoteTable(ConnectorSession session, SchemaTableName schemaTableName, boolean getCached)
    {
        TableIdentifier tableIdentifier = toIdentifier(schemaTableName);
        return toRemoteTableIfExists(session, tableIdentifier, getCached)
                .orElseGet(() -> toRemoteIdentifier(session, tableIdentifier));
    }

    private Optional<TableIdentifier> toRemoteTableIfExists(ConnectorSession session, TableIdentifier tableIdentifier, boolean getCached)
    {
        return toRemoteObject(tableIdentifier, () -> findRemoteTable(session, tableIdentifier), getCached);
    }

    private TableIdentifier findRemoteTable(ConnectorSession session, TableIdentifier tableIdentifier)
    {
        SessionContext sessionContext = convert(session);
        Namespace remoteNamespace = toRemoteNamespace(session, tableIdentifier.namespace());
        Supplier<List<TableIdentifier>> listing = () -> {
            try {
                return ImmutableList.copyOf(apiCallStats.measure("listTables", () -> restSessionCatalog.listTables(sessionContext, remoteNamespace)));
            }
            catch (RESTException e) {
                throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list tables", e);
            }
        };
        return matchAgainstNamespaceListing(session, tableIdentifier, remoteNamespace, namespaceTableListingCache, listing, "table")
                .orElseThrow(RemoteObjectNotFoundException::new);
    }

    private TableIdentifier toRemoteView(ConnectorSession session, SchemaTableName schemaViewName, boolean getCached)
    {
        TableIdentifier tableIdentifier = toIdentifier(schemaViewName);
        return toRemoteViewIfExists(session, tableIdentifier, getCached)
                .orElseGet(() -> toRemoteIdentifier(session, tableIdentifier));
    }

    private Optional<TableIdentifier> toRemoteViewIfExists(ConnectorSession session, TableIdentifier tableIdentifier, boolean getCached)
    {
        if (!viewEndpointsEnabled) {
            return Optional.empty();
        }
        return toRemoteObject(tableIdentifier, () -> findRemoteView(session, tableIdentifier), getCached);
    }

    private TableIdentifier findRemoteView(ConnectorSession session, TableIdentifier tableIdentifier)
    {
        SessionContext sessionContext = convert(session);
        Namespace remoteNamespace = toRemoteNamespace(session, tableIdentifier.namespace());
        Supplier<List<TableIdentifier>> listing = () -> {
            try {
                return ImmutableList.copyOf(apiCallStats.measure("listViews", () -> restSessionCatalog.listViews(sessionContext, remoteNamespace)));
            }
            catch (RESTException e) {
                throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list views", e);
            }
        };
        return matchAgainstNamespaceListing(session, tableIdentifier, remoteNamespace, namespaceViewListingCache, listing, "view")
                .orElseThrow(RemoteObjectNotFoundException::new);
    }

    /**
     * Resolves {@code tableIdentifier} against the namespace listing, using the listing cache when enabled.
     * A miss against an already-cached entry triggers a single refresh, because the entry may predate an
     * out-of-band creation; a miss against a freshly fetched listing is authoritative.
     */
    private Optional<TableIdentifier> matchAgainstNamespaceListing(
            ConnectorSession session,
            TableIdentifier tableIdentifier,
            Namespace remoteNamespace,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> listingCache,
            Supplier<List<TableIdentifier>> listing,
            String objectKind)
    {
        if (listingCache.isEmpty()) {
            return matchRemoteIdentifier(tableIdentifier, listing.get(), objectKind);
        }
        Cache<NamespaceListingKey, List<TableIdentifier>> cache = listingCache.get();
        NamespaceListingKey key = namespaceListingKey(session, remoteNamespace);
        List<TableIdentifier> cached = cache.getIfPresent(key);
        if (cached == null) {
            return matchRemoteIdentifier(tableIdentifier, cacheGet(cache, key, listing), objectKind);
        }
        Optional<TableIdentifier> match = matchRemoteIdentifier(tableIdentifier, cached, objectKind);
        if (match.isPresent()) {
            return match;
        }
        cache.invalidate(key);
        return matchRemoteIdentifier(tableIdentifier, cacheGet(cache, key, listing), objectKind);
    }

    private static List<TableIdentifier> cacheGet(
            Cache<NamespaceListingKey, List<TableIdentifier>> cache,
            NamespaceListingKey key,
            Supplier<List<TableIdentifier>> listing)
    {
        try {
            return uncheckedCacheGet(cache, key, listing);
        }
        catch (UncheckedExecutionException e) {
            // Surface the TrinoException thrown by the listing supplier rather than Guava's wrapper.
            throwIfUnchecked(e.getCause());
            throw e;
        }
    }

    private NamespaceListingKey namespaceListingKey(ConnectorSession session, Namespace namespace)
    {
        // A REST server may filter listings by the authenticated principal, so sharing an entry across
        // users would leak metadata. The digest partitions by per-user token without storing it.
        if (sessionType != SessionType.USER) {
            return new NamespaceListingKey(namespace, Optional.empty(), Optional.empty());
        }
        return new NamespaceListingKey(
                namespace,
                Optional.of(session.getUser()),
                hashExtraCredentials(session.getIdentity().getExtraCredentials()));
    }

    private static Optional<String> hashExtraCredentials(Map<String, String> extraCredentials)
    {
        if (extraCredentials.isEmpty()) {
            return Optional.empty();
        }
        Hasher hasher = Hashing.sha256().newHasher();
        extraCredentials.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    // Length prefix each field: extraCredentials values need only be US-ASCII and the server
                    // URL-decodes them, so a value can contain whatever byte a separator would use.
                    byte[] key = entry.getKey().getBytes(UTF_8);
                    byte[] value = entry.getValue().getBytes(UTF_8);
                    hasher.putInt(key.length);
                    hasher.putBytes(key);
                    hasher.putInt(value.length);
                    hasher.putBytes(value);
                });
        return Optional.of(hasher.hash().toString());
    }

    private static Optional<TableIdentifier> matchRemoteIdentifier(
            TableIdentifier tableIdentifier,
            List<TableIdentifier> remoteIdentifiers,
            String objectKind)
    {
        TableIdentifier matching = null;
        for (TableIdentifier identifier : remoteIdentifiers) {
            if (identifier.name().equalsIgnoreCase(tableIdentifier.name())) {
                if (matching != null) {
                    throw new TrinoException(NOT_SUPPORTED, "Duplicate " + objectKind + " names are not supported with Iceberg REST catalog: "
                            + String.join(", ", matching.name(), identifier.name()));
                }
                matching = identifier;
            }
        }
        return Optional.ofNullable(matching);
    }

    private Optional<TableIdentifier> toRemoteObject(TableIdentifier tableIdentifier, Supplier<TableIdentifier> remoteObjectProvider, boolean getCached)
    {
        if (caseInsensitiveNameMatching) {
            try {
                if (getCached) {
                    return Optional.of(getAndCache(tableIdentifier, remoteObjectProvider));
                }
                return Optional.of(remoteObjectProvider.get());
            }
            catch (RemoteObjectNotFoundException e) {
                return Optional.empty();
            }
        }
        return Optional.of(tableIdentifier);
    }

    private TableIdentifier getAndCache(TableIdentifier tableIdentifier, Supplier<TableIdentifier> remoteObjectProvider)
    {
        try {
            return uncheckedCacheGet(remoteTableMappingCache, tableIdentifier, remoteObjectProvider);
        }
        catch (UncheckedExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw e;
        }
    }

    private TableIdentifier toRemoteIdentifier(ConnectorSession session, TableIdentifier tableIdentifier)
    {
        return TableIdentifier.of(toRemoteNamespace(session, tableIdentifier.namespace()), tableIdentifier.name());
    }

    private Namespace toRemoteNamespace(ConnectorSession session, Namespace trinoNamespace)
    {
        if (caseInsensitiveNameMatching) {
            return uncheckedCacheGet(remoteNamespaceMappingCache, trinoNamespace, () -> findRemoteNamespace(session, trinoNamespace));
        }
        return trinoNamespace;
    }

    private Namespace findRemoteNamespace(ConnectorSession session, Namespace trinoNamespace)
    {
        List<Namespace> matchingRemoteNamespaces = listNamespaces(session, Namespace.empty()).stream()
                .filter(ns -> toTrinoNamespace(ns).equals(trinoNamespace))
                .collect(toImmutableList());
        if (matchingRemoteNamespaces.size() > 1) {
            throw new TrinoException(NOT_SUPPORTED, "Duplicate namespace names are not supported with Iceberg REST catalog: " + matchingRemoteNamespaces);
        }
        return matchingRemoteNamespaces.isEmpty() ? trinoNamespace : matchingRemoteNamespaces.getFirst();
    }

    private List<Namespace> listNamespaces(ConnectorSession session, Namespace parentNamespace)
    {
        return listNamespaces(convert(session), parentNamespace);
    }

    private List<Namespace> listNamespaceIfExists(SessionContext sessionContext, Namespace namespace)
    {
        try {
            return Stream.concat(Stream.of(namespace), listNamespaces(sessionContext, namespace).stream()).toList();
        }
        catch (NoSuchNamespaceException e) {
            return ImmutableList.of();
        }
    }

    private List<Namespace> listNamespaces(SessionContext sessionContext, Namespace parentNamespace)
    {
        List<Namespace> childNamespaces;
        try {
            childNamespaces = apiCallStats.measure("listNamespaces", () -> restSessionCatalog.listNamespaces(sessionContext, parentNamespace), NoSuchNamespaceException.class);
        }
        catch (RESTException e) {
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to list namespaces", e);
        }
        return childNamespaces.stream().flatMap(childNamespace -> listNamespaceIfExists(sessionContext, childNamespace).stream()).toList();
    }

    private static Namespace toTrinoNamespace(Namespace namespace)
    {
        return Namespace.of(Arrays.stream(namespace.levels()).map(level -> level.toLowerCase(ENGLISH)).toArray(String[]::new));
    }

    private static class RemoteObjectNotFoundException
            extends RuntimeException
    {
        public RemoteObjectNotFoundException()
        {
            // This exception is a sentinel used only to signal a cache miss to the enclosing catch;
            // it never escapes and is never logged, so the stack trace is pointless overhead and is suppressed.
            super(null, null, false, false);
        }
    }
}
