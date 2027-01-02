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
package io.trino.plugin.hive.metastore.file;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSet.Builder;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.json.JsonCodec;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.metastore.Database;
import io.trino.metastore.HiveBasicStatistics;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HivePrincipal;
import io.trino.metastore.HivePrivilegeInfo;
import io.trino.metastore.HivePrivilegeInfo.HivePrivilege;
import io.trino.metastore.HiveType;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.SchemaAlreadyExistsException;
import io.trino.metastore.StatisticsUpdateMode;
import io.trino.metastore.Table;
import io.trino.metastore.TableAlreadyExistsException;
import io.trino.metastore.TableInfo;
import io.trino.plugin.hive.PartitionNotFoundException;
import io.trino.plugin.hive.TableType;
import io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig.VersionCompatibility;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnNotFoundException;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.RoleGrant;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.hash.Hashing.sha256;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.json.JsonCodec.listJsonCodec;
import static io.trino.metastore.HivePrivilegeInfo.HivePrivilege.OWNERSHIP;
import static io.trino.metastore.Partitions.escapePathName;
import static io.trino.metastore.Partitions.toPartitionValues;
import static io.trino.metastore.Partitions.unescapePathName;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_CONCURRENT_MODIFICATION_DETECTED;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_METASTORE_ERROR;
import static io.trino.plugin.hive.HiveMetadata.TRINO_QUERY_ID_NAME;
import static io.trino.plugin.hive.HivePartitionManager.extractPartitionValues;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.TableType.MATERIALIZED_VIEW;
import static io.trino.plugin.hive.ViewReaderUtil.isSomeKindOfAView;
import static io.trino.plugin.hive.metastore.MetastoreUtil.getHiveBasicStatistics;
import static io.trino.plugin.hive.metastore.MetastoreUtil.makePartitionName;
import static io.trino.plugin.hive.metastore.MetastoreUtil.updateStatisticsParameters;
import static io.trino.plugin.hive.metastore.MetastoreUtil.verifyCanDropColumn;
import static io.trino.plugin.hive.metastore.file.ColumnStatistics.fromHiveColumnStatistics;
import static io.trino.plugin.hive.metastore.file.FileHiveMetastore.SchemaType.DATABASE;
import static io.trino.plugin.hive.metastore.file.FileHiveMetastore.SchemaType.PARTITION;
import static io.trino.plugin.hive.metastore.file.FileHiveMetastore.SchemaType.TABLE;
import static io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig.VERSION_COMPATIBILITY_CONFIG;
import static io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig.VersionCompatibility.UNSAFE_ASSUME_COMPATIBILITY;
import static io.trino.plugin.hive.util.HiveUtil.DELTA_LAKE_PROVIDER;
import static io.trino.plugin.hive.util.HiveUtil.SPARK_TABLE_PROVIDER_KEY;
import static io.trino.plugin.hive.util.HiveUtil.escapeSchemaName;
import static io.trino.plugin.hive.util.HiveUtil.escapeTableName;
import static io.trino.plugin.hive.util.HiveUtil.isIcebergTable;
import static io.trino.spi.StandardErrorCode.ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.NOT_FOUND;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.security.PrincipalType.ROLE;
import static io.trino.spi.security.PrincipalType.USER;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toSet;

@ThreadSafe
public class FileHiveMetastore
        implements HiveMetastore
{
    private static final String PUBLIC_ROLE_NAME = "public";
    private static final String ADMIN_ROLE_NAME = "admin";
    private static final String TRINO_SCHEMA_FILE_NAME_SUFFIX = ".trinoSchema";
    private static final String TRINO_PERMISSIONS_DIRECTORY_NAME = ".trinoPermissions";
    private static final String TRINO_FUNCTIONS_DIRECTORY_NAME = ".trinoFunction";
    private static final String ROLES_FILE_NAME = ".roles";
    private static final String ROLE_GRANTS_FILE_NAME = ".roleGrants";
    // todo there should be a way to manage the admins list
    private static final Set<String> ADMIN_USERS = ImmutableSet.of("admin", "hive", "hdfs");

    // 128 is equals to the max database name length of Thrift Hive metastore
    private static final int MAX_NAME_LENGTH = 128;

    private final String currentVersion;
    private final VersionCompatibility versionCompatibility;
    // The file system is thread safe, but reads must not see an unfinished update. Reads share the lock, as each
    // is a round trip to the file system and queries look up their tables concurrently. Error Prone does not check
    // guards of type ReadWriteLock, so only the helpers guarded by the write lock are verified at compile time.
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final Lock readLock = lock.readLock();
    private final Lock writeLock = lock.writeLock();
    @GuardedBy("lock")
    private final TrinoFileSystem fileSystem;
    private final Location catalogDirectory;
    private final boolean disableLocationChecks;
    private final boolean hideDeltaLakeTables;

    private final JsonCodec<DatabaseMetadata> databaseCodec = jsonCodec(DatabaseMetadata.class);
    private final JsonCodec<TableMetadata> tableCodec = jsonCodec(TableMetadata.class);
    private final JsonCodec<PartitionMetadata> partitionCodec = jsonCodec(PartitionMetadata.class);
    private final JsonCodec<List<PermissionMetadata>> permissionsCodec = listJsonCodec(PermissionMetadata.class);
    private final JsonCodec<LanguageFunction> functionCodec = jsonCodec(LanguageFunction.class);
    private final JsonCodec<List<String>> rolesCodec = listJsonCodec(String.class);
    private final JsonCodec<List<HiveRoleGrant>> roleGrantsCodec = listJsonCodec(HiveRoleGrant.class);

    public FileHiveMetastore(NodeVersion nodeVersion, TrinoFileSystemFactory fileSystemFactory, boolean hideDeltaLakeTables, FileHiveMetastoreConfig config)
    {
        this.currentVersion = nodeVersion.toString();
        this.versionCompatibility = requireNonNull(config.getVersionCompatibility(), "config.getVersionCompatibility() is null");
        this.fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser(config.getMetastoreUser()));
        this.catalogDirectory = Location.of(requireNonNull(config.getCatalogDirectory(), "catalogDirectory is null"));
        this.disableLocationChecks = config.isDisableLocationChecks();
        this.hideDeltaLakeTables = hideDeltaLakeTables;
    }

    @Override
    public void createDatabase(Database database)
    {
        writeLock.lock();
        try {
            requireNonNull(database, "database is null");
            database = new Database(
                    // Store name in lowercase for compatibility with HMS (and Glue)
                    database.getDatabaseName().toLowerCase(ENGLISH),
                    database.getLocation(),
                    database.getOwnerName(),
                    database.getOwnerType(),
                    database.getComment(),
                    database.getParameters());

            verifyDatabaseNameLength(database.getDatabaseName());

            Optional<Database> existingDatabase = getDatabase(database.getDatabaseName());
            if (existingDatabase.isPresent()) {
                // Do not throw SchemaAlreadyExistsException if this query has already created the database.
                // This may happen when an actually successful metastore create call is retried
                // because of a timeout on our side.
                String expectedQueryId = database.getParameters().get(TRINO_QUERY_ID_NAME);
                if (expectedQueryId != null && expectedQueryId.equals(existingDatabase.get().getParameters().get(TRINO_QUERY_ID_NAME))) {
                    return;
                }
                throw new SchemaAlreadyExistsException(database.getDatabaseName());
            }

            Location databaseMetadataDirectory = getDatabaseMetadataDirectory(database.getDatabaseName());
            writeSchemaFile(DATABASE, databaseMetadataDirectory, databaseCodec, new DatabaseMetadata(currentVersion, database), false);
            try {
                fileSystem.createDirectory(databaseMetadataDirectory);
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, "Could not write database", e);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void dropDatabase(String databaseName, boolean deleteData)
    {
        writeLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");

            // Database names are stored lowercase. Accept non-lowercase name for compatibility with HMS (and Glue)
            databaseName = databaseName.toLowerCase(ENGLISH);

            getRequiredDatabase(databaseName);
            if (!getTables(databaseName).isEmpty()) {
                throw new TrinoException(HIVE_METASTORE_ERROR, "Database " + databaseName + " is not empty");
            }

            // Either delete the entire database directory or just its metadata files
            if (deleteData) {
                deleteDirectoryAndSchema(DATABASE, getDatabaseMetadataDirectory(databaseName));
            }
            else {
                deleteSchemaFile(DATABASE, getDatabaseMetadataDirectory(databaseName));
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void renameDatabase(String databaseName, String newDatabaseName)
    {
        writeLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");
            requireNonNull(newDatabaseName, "newDatabaseName is null");

            verifyDatabaseNameLength(newDatabaseName);
            getRequiredDatabase(databaseName);
            verifyDatabaseNotExists(newDatabaseName);

            Location oldDatabaseMetadataDirectory = getDatabaseMetadataDirectory(databaseName);
            Location newDatabaseMetadataDirectory = getDatabaseMetadataDirectory(newDatabaseName);
            try {
                renameSchemaFile(DATABASE, oldDatabaseMetadataDirectory, newDatabaseMetadataDirectory);
                fileSystem.renameDirectory(oldDatabaseMetadataDirectory, newDatabaseMetadataDirectory);
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, e);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void setDatabaseOwner(String databaseName, HivePrincipal principal)
    {
        writeLock.lock();
        try {
            Database database = getRequiredDatabase(databaseName);
            Location databaseMetadataDirectory = getDatabaseMetadataDirectory(database.getDatabaseName());
            Database newDatabase = Database.builder(database)
                    .setOwnerName(Optional.of(principal.getName()))
                    .setOwnerType(Optional.of(principal.getType()))
                    .build();

            writeSchemaFile(DATABASE, databaseMetadataDirectory, databaseCodec, new DatabaseMetadata(currentVersion, newDatabase), true);
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public Optional<Database> getDatabase(String databaseName)
    {
        readLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");

            // Database names are stored lowercase. Accept non-lowercase name for compatibility with HMS (and Glue)
            String normalizedName = databaseName.toLowerCase(ENGLISH);

            Location databaseMetadataDirectory = getDatabaseMetadataDirectory(normalizedName);
            return readSchemaFile(DATABASE, databaseMetadataDirectory, databaseCodec)
                    .map(databaseMetadata -> {
                        checkVersion(databaseMetadata.getWriterVersion());
                        return databaseMetadata.toDatabase(normalizedName, databaseMetadataDirectory.toString());
                    });
        }
        finally {
            readLock.unlock();
        }
    }

    private Database getRequiredDatabase(String databaseName)
    {
        return getDatabase(databaseName)
                .orElseThrow(() -> new SchemaNotFoundException(databaseName));
    }

    private static void verifyDatabaseNameLength(String databaseName)
    {
        if (databaseName.length() > MAX_NAME_LENGTH) {
            throw new TrinoException(NOT_SUPPORTED, format("Schema name must be shorter than or equal to '%s' characters but got '%s'", MAX_NAME_LENGTH, databaseName.length()));
        }
    }

    private static void verifyTableNameLength(String tableName)
    {
        if (tableName.length() > MAX_NAME_LENGTH) {
            throw new TrinoException(NOT_SUPPORTED, format("Table name must be shorter than or equal to '%s' characters but got '%s'", MAX_NAME_LENGTH, tableName.length()));
        }
    }

    private void verifyDatabaseNotExists(String databaseName)
    {
        if (getDatabase(databaseName).isPresent()) {
            throw new SchemaAlreadyExistsException(databaseName);
        }
    }

    @Override
    public List<String> getAllDatabases()
    {
        readLock.lock();
        try {
            String prefix = catalogDirectory.toString();
            Set<String> databases = new HashSet<>();

            FileIterator iterator = fileSystem.listFiles(catalogDirectory);
            while (iterator.hasNext()) {
                Location location = iterator.next().location();

                String child = location.toString().substring(prefix.length());
                if (child.startsWith("/")) {
                    child = child.substring(1);
                }

                int length = child.length() - TRINO_SCHEMA_FILE_NAME_SUFFIX.length();
                if ((length > 1) && !child.contains("/") && child.startsWith(".") &&
                        child.endsWith(TRINO_SCHEMA_FILE_NAME_SUFFIX)) {
                    databases.add(child.substring(1, length));
                }
            }

            return ImmutableList.copyOf(databases);
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public void createTable(Table table, PrincipalPrivileges principalPrivileges)
    {
        writeLock.lock();
        try {
            verifyTableNameLength(table.getTableName());
            verifyDatabaseExists(table.getDatabaseName());

            Optional<Table> existingTable = getTable(table.getDatabaseName(), table.getTableName());
            if (existingTable.isPresent()) {
                // Do not throw TableAlreadyExistsException if this query has already created the table.
                // This may happen when an actually successful metastore create call is retried
                // because of a timeout on our side.
                String expectedQueryId = table.getParameters().get(TRINO_QUERY_ID_NAME);
                if (expectedQueryId != null && expectedQueryId.equals(existingTable.get().getParameters().get(TRINO_QUERY_ID_NAME))) {
                    return;
                }
                throw new TableAlreadyExistsException(new SchemaTableName(table.getDatabaseName(), table.getTableName()));
            }

            Location tableMetadataDirectory = getTableMetadataDirectory(table);

            // validate table location
            if (isSomeKindOfAView(table)) {
                checkArgument(table.getStorage().getLocation().isEmpty(), "Storage location for view must be empty");
            }
            else if (table.getTableType().equals(MANAGED_TABLE.name())) {
                if (!disableLocationChecks && !table.getStorage().getLocation().contains(tableMetadataDirectory.toString())) {
                    throw new TrinoException(HIVE_METASTORE_ERROR, "Table directory must be " + tableMetadataDirectory);
                }
            }
            else if (table.getTableType().equals(EXTERNAL_TABLE.name())) {
                if (!disableLocationChecks) {
                    try {
                        Location externalLocation = Location.of(table.getStorage().getLocation());
                        if (!fileSystem.directoryExists(externalLocation).orElse(true)) {
                            throw new TrinoException(HIVE_METASTORE_ERROR, "External table location does not exist");
                        }
                    }
                    catch (IOException e) {
                        throw new TrinoException(HIVE_METASTORE_ERROR, "Could not validate external location", e);
                    }
                }
            }
            else if (!table.getTableType().equals(MATERIALIZED_VIEW.name())) {
                throw new TrinoException(NOT_SUPPORTED, "Table type not supported: " + table.getTableType());
            }

            writeSchemaFile(TABLE, tableMetadataDirectory, tableCodec, new TableMetadata(currentVersion, table), false);

            for (Entry<String, Collection<HivePrivilegeInfo>> entry : principalPrivileges.getUserPrivileges().asMap().entrySet()) {
                setTablePrivileges(new HivePrincipal(USER, entry.getKey()), table.getDatabaseName(), table.getTableName(), entry.getValue());
            }
            for (Entry<String, Collection<HivePrivilegeInfo>> entry : principalPrivileges.getRolePrivileges().asMap().entrySet()) {
                setTablePrivileges(new HivePrincipal(ROLE, entry.getKey()), table.getDatabaseName(), table.getTableName(), entry.getValue());
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public Optional<Table> getTable(String databaseName, String tableName)
    {
        readLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");
            requireNonNull(tableName, "tableName is null");

            Location tableMetadataDirectory = getTableMetadataDirectory(databaseName, tableName);
            return readSchemaFile(TABLE, tableMetadataDirectory, tableCodec)
                    .map(tableMetadata -> {
                        checkVersion(tableMetadata.getWriterVersion());
                        return tableMetadata.toTable(databaseName, tableName, tableMetadataDirectory.toString());
                    });
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public void setTableOwner(String databaseName, String tableName, HivePrincipal principal)
    {
        writeLock.lock();
        try {
            // TODO Add role support https://github.com/trinodb/trino/issues/5706
            if (principal.getType() != USER) {
                throw new TrinoException(NOT_SUPPORTED, "Setting table owner type as a role is not supported");
            }

            Table table = getRequiredTable(databaseName, tableName);
            Location tableMetadataDirectory = getTableMetadataDirectory(table);
            Table newTable = Table.builder(table)
                    .setOwner(Optional.of(principal.getName()))
                    .build();

            writeSchemaFile(TABLE, tableMetadataDirectory, tableCodec, new TableMetadata(currentVersion, newTable), true);
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public Map<String, HiveColumnStatistics> getTableColumnStatistics(String databaseName, String tableName, Set<String> columnNames)
    {
        readLock.lock();
        try {
            checkArgument(!columnNames.isEmpty(), "columnNames is empty");
            Location tableMetadataDirectory = getTableMetadataDirectory(databaseName, tableName);
            TableMetadata tableMetadata = readSchemaFile(TABLE, tableMetadataDirectory, tableCodec)
                    .orElseThrow(() -> new TableNotFoundException(new SchemaTableName(databaseName, tableName)));
            checkVersion(tableMetadata.getWriterVersion());
            return toHiveColumnStats(columnNames, tableMetadata.getParameters(), tableMetadata.getColumnStatistics());
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public Map<String, Map<String, HiveColumnStatistics>> getPartitionColumnStatistics(String databaseName, String tableName, Set<String> partitionNames, Set<String> columnNames)
    {
        readLock.lock();
        try {
            checkArgument(!columnNames.isEmpty(), "columnNames is empty");
            ImmutableMap.Builder<String, Map<String, HiveColumnStatistics>> result = ImmutableMap.builder();
            for (String partitionName : partitionNames) {
                result.put(partitionName, getPartitionStatisticsInternal(databaseName, tableName, partitionName, columnNames));
            }
            return result.buildOrThrow();
        }
        finally {
            readLock.unlock();
        }
    }

    @GuardedBy("lock")
    private Map<String, HiveColumnStatistics> getPartitionStatisticsInternal(String databaseName, String tableName, String partitionName, Set<String> columnNames)
    {
        Location partitionDirectory = getPartitionMetadataDirectory(databaseName, tableName, partitionName);
        PartitionMetadata partitionMetadata = readSchemaFile(PARTITION, partitionDirectory, partitionCodec)
                .orElseThrow(() -> new PartitionNotFoundException(new SchemaTableName(databaseName, tableName), extractPartitionValues(partitionName)));
        return toHiveColumnStats(columnNames, partitionMetadata.getParameters(), partitionMetadata.getColumnStatistics());
    }

    private Table getRequiredTable(String databaseName, String tableName)
    {
        return getTable(databaseName, tableName)
                .orElseThrow(() -> new TableNotFoundException(new SchemaTableName(databaseName, tableName)));
    }

    private void verifyDatabaseExists(String databaseName)
    {
        if (getDatabase(databaseName).isEmpty()) {
            throw new SchemaNotFoundException(databaseName);
        }
    }

    private void verifyTableNotExists(String newDatabaseName, String newTableName)
    {
        if (getTable(newDatabaseName, newTableName).isPresent()) {
            throw new TableAlreadyExistsException(new SchemaTableName(newDatabaseName, newTableName));
        }
    }

    @Override
    public void updateTableStatistics(String databaseName, String tableName, OptionalLong acidWriteId, StatisticsUpdateMode mode, PartitionStatistics statisticsUpdate)
    {
        writeLock.lock();
        try {
            Location tableMetadataDirectory = getTableMetadataDirectory(databaseName, tableName);
            TableMetadata tableMetadata = readSchemaFile(TABLE, tableMetadataDirectory, tableCodec)
                    .orElseThrow(() -> new TableNotFoundException(new SchemaTableName(databaseName, tableName)));
            checkVersion(tableMetadata.getWriterVersion());

            PartitionStatistics originalStatistics = toHivePartitionStatistics(tableMetadata.getParameters(), tableMetadata.getColumnStatistics());
            PartitionStatistics updatedStatistics = mode.updatePartitionStatistics(originalStatistics, statisticsUpdate);

            TableMetadata updatedMetadata = tableMetadata
                    .withParameters(currentVersion, updateStatisticsParameters(tableMetadata.getParameters(), updatedStatistics.basicStatistics()))
                    .withColumnStatistics(currentVersion, fromHiveColumnStats(updatedStatistics.columnStatistics()));

            writeSchemaFile(TABLE, tableMetadataDirectory, tableCodec, updatedMetadata, true);
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void updatePartitionStatistics(Table table, StatisticsUpdateMode mode, Map<String, PartitionStatistics> partitionUpdates)
    {
        writeLock.lock();
        try {
            partitionUpdates.forEach((partitionName, partitionUpdate) -> {
                Location partitionDirectory = getPartitionMetadataDirectory(table, partitionName);
                PartitionMetadata partitionMetadata = readSchemaFile(PARTITION, partitionDirectory, partitionCodec)
                        .orElseThrow(() -> new PartitionNotFoundException(table.getSchemaTableName(), extractPartitionValues(partitionName)));
                PartitionStatistics originalStatistics = toHivePartitionStatistics(partitionMetadata.getParameters(), partitionMetadata.getColumnStatistics());

                PartitionStatistics updatedStatistics = mode.updatePartitionStatistics(originalStatistics, partitionUpdate);

                PartitionMetadata updatedMetadata = partitionMetadata
                        .withParameters(updateStatisticsParameters(partitionMetadata.getParameters(), updatedStatistics.basicStatistics()))
                        .withColumnStatistics(fromHiveColumnStats(updatedStatistics.columnStatistics()));

                writeSchemaFile(PARTITION, partitionDirectory, partitionCodec, updatedMetadata, true);
            });
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public List<TableInfo> getTables(String databaseName)
    {
        readLock.lock();
        try {
            return doListAllTables(databaseName, _ -> true);
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public List<String> getTableNamesWithParameters(String databaseName, String parameterKey, Set<String> parameterValues)
    {
        readLock.lock();
        try {
            requireNonNull(parameterKey, "parameterKey is null");
            return doListAllTables(databaseName, table -> parameterValues.contains(table.getParameters().get(parameterKey))).stream()
                    .map(tableInfo -> tableInfo.tableName().getTableName())
                    .collect(toImmutableList());
        }
        finally {
            readLock.unlock();
        }
    }

    @GuardedBy("lock")
    private List<TableInfo> doListAllTables(String databaseName, Predicate<TableMetadata> tableMetadataPredicate)
    {
        requireNonNull(databaseName, "databaseName is null");

        Optional<Database> database = getDatabase(databaseName);
        if (database.isEmpty()) {
            return ImmutableList.of();
        }

        Location metadataDirectory = getDatabaseMetadataDirectory(databaseName);
        try {
            String prefix = metadataDirectory.toString();
            if (!prefix.endsWith("/")) {
                prefix += "/";
            }
            Set<TableInfo> tables = new HashSet<>();

            for (Location subdirectory : fileSystem.listDirectories(metadataDirectory)) {
                String locationString = subdirectory.toString();
                verify(locationString.startsWith(prefix) && locationString.endsWith("/"), "Unexpected subdirectory %s when listing %s", subdirectory, metadataDirectory);

                String tableName = locationString.substring(prefix.length(), locationString.length() - 1);
                Location schemaFileLocation = subdirectory.appendPath(TRINO_SCHEMA_FILE_NAME_SUFFIX);
                readFile("table schema", schemaFileLocation, tableCodec).ifPresent(tableMetadata -> {
                    checkVersion(tableMetadata.getWriterVersion());
                    if ((hideDeltaLakeTables && DELTA_LAKE_PROVIDER.equals(tableMetadata.getParameters().get(SPARK_TABLE_PROVIDER_KEY)))
                            || !tableMetadataPredicate.test(tableMetadata)) {
                        return;
                    }
                    tables.add(new TableInfo(
                            new SchemaTableName(databaseName, tableName),
                            TableInfo.ExtendedRelationType.fromTableTypeAndComment(tableMetadata.getTableType(), tableMetadata.getParameters().get(TABLE_COMMENT))));
                });
            }

            return ImmutableList.copyOf(tables);
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
    }

    @Override
    public void dropTable(String databaseName, String tableName, boolean deleteData)
    {
        writeLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");
            requireNonNull(tableName, "tableName is null");

            Table table = getRequiredTable(databaseName, tableName);

            Location tableMetadataDirectory = getTableMetadataDirectory(databaseName, tableName);

            if (deleteData) {
                deleteDirectoryAndSchema(TABLE, tableMetadataDirectory);
            }
            else {
                deleteSchemaFile(TABLE, tableMetadataDirectory);
                deleteTablePrivileges(table);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void replaceTable(String databaseName, String tableName, Table newTable, PrincipalPrivileges principalPrivileges, Map<String, String> environmentContext)
    {
        writeLock.lock();
        try {
            Table table = getRequiredTable(databaseName, tableName);
            if (!table.getDatabaseName().equals(databaseName) || !table.getTableName().equals(tableName)) {
                throw new TrinoException(HIVE_METASTORE_ERROR, "Replacement table must have same name");
            }

            if (isIcebergTable(table) && !Objects.equals(table.getParameters().get("metadata_location"), newTable.getParameters().get("previous_metadata_location"))) {
                throw new TrinoException(HIVE_CONCURRENT_MODIFICATION_DETECTED, "Cannot update Iceberg table: supplied previous location does not match current location");
            }

            Location tableMetadataDirectory = getTableMetadataDirectory(table);
            writeSchemaFile(TABLE, tableMetadataDirectory, tableCodec, new TableMetadata(currentVersion, newTable), true);

            // replace existing permissions
            deleteTablePrivileges(table);

            for (Entry<String, Collection<HivePrivilegeInfo>> entry : principalPrivileges.getUserPrivileges().asMap().entrySet()) {
                setTablePrivileges(new HivePrincipal(USER, entry.getKey()), table.getDatabaseName(), table.getTableName(), entry.getValue());
            }
            for (Entry<String, Collection<HivePrivilegeInfo>> entry : principalPrivileges.getRolePrivileges().asMap().entrySet()) {
                setTablePrivileges(new HivePrincipal(ROLE, entry.getKey()), table.getDatabaseName(), table.getTableName(), entry.getValue());
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void renameTable(String databaseName, String tableName, String newDatabaseName, String newTableName)
    {
        writeLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");
            requireNonNull(tableName, "tableName is null");
            requireNonNull(newDatabaseName, "newDatabaseName is null");
            requireNonNull(newTableName, "newTableName is null");

            Table table = getRequiredTable(databaseName, tableName);
            getRequiredDatabase(newDatabaseName);

            // verify new table does not exist
            verifyTableNameLength(newTableName);
            verifyTableNotExists(newDatabaseName, newTableName);

            Location oldPath = getTableMetadataDirectory(databaseName, tableName);
            Location newPath = getTableMetadataDirectory(newDatabaseName, newTableName);

            try {
                if (isIcebergTable(table)) {
                    fileSystem.createDirectory(newPath);
                    // Iceberg metadata references files in the old path, so these cannot be moved. Moving table description (metadata from metastore perspective) only.
                    fileSystem.renameFile(getSchemaFile(TABLE, oldPath), getSchemaFile(TABLE, newPath));
                    // TODO drop data files when table is being dropped
                }
                else {
                    fileSystem.renameDirectory(oldPath, newPath);
                }
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, e);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void commentTable(String databaseName, String tableName, Optional<String> comment)
    {
        writeLock.lock();
        try {
            alterTable(databaseName, tableName, oldTable -> {
                Map<String, String> parameters = oldTable.getParameters().entrySet().stream()
                        .filter(entry -> !entry.getKey().equals(TABLE_COMMENT))
                        .collect(Collectors.toMap(Entry::getKey, Entry::getValue));
                comment.ifPresent(value -> parameters.put(TABLE_COMMENT, value));

                return oldTable.withParameters(currentVersion, parameters);
            });
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void commentColumn(String databaseName, String tableName, String columnName, Optional<String> comment)
    {
        writeLock.lock();
        try {
            alterTable(databaseName, tableName, table -> table
                    .withDataColumns(currentVersion, updateColumnComment(table.getDataColumns(), columnName, comment))
                    .withPartitionColumns(currentVersion, updateColumnComment(table.getPartitionColumns(), columnName, comment)));
        }
        finally {
            writeLock.unlock();
        }
    }

    private static List<Column> updateColumnComment(List<Column> originalColumns, String columnName, Optional<String> comment)
    {
        return Lists.transform(originalColumns, column -> column.getName().equals(columnName)
                ? new Column(column.getName(), column.getType(), comment, column.getProperties())
                : column);
    }

    @Override
    public void addColumn(String databaseName, String tableName, String columnName, HiveType columnType, String columnComment)
    {
        writeLock.lock();
        try {
            alterTable(databaseName, tableName, oldTable -> {
                if (oldTable.getColumn(columnName).isPresent()) {
                    throw new TrinoException(ALREADY_EXISTS, "Column already exists: " + columnName);
                }

                return oldTable.withDataColumns(
                        currentVersion,
                        ImmutableList.<Column>builder()
                                .addAll(oldTable.getDataColumns())
                                .add(new Column(columnName, columnType, Optional.ofNullable(columnComment), ImmutableMap.of()))
                                .build());
            });
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void renameColumn(String databaseName, String tableName, String oldColumnName, String newColumnName)
    {
        writeLock.lock();
        try {
            alterTable(databaseName, tableName, oldTable -> {
                if (oldTable.getColumn(newColumnName).isPresent()) {
                    throw new TrinoException(ALREADY_EXISTS, "Column already exists: " + newColumnName);
                }
                if (oldTable.getColumn(oldColumnName).isEmpty()) {
                    SchemaTableName name = new SchemaTableName(databaseName, tableName);
                    throw new ColumnNotFoundException(name, oldColumnName);
                }
                for (Column column : oldTable.getPartitionColumns()) {
                    if (column.getName().equals(oldColumnName)) {
                        throw new TrinoException(NOT_SUPPORTED, "Renaming partition columns is not supported");
                    }
                }

                ImmutableList.Builder<Column> newDataColumns = ImmutableList.builder();
                for (Column fieldSchema : oldTable.getDataColumns()) {
                    if (fieldSchema.getName().equals(oldColumnName)) {
                        newDataColumns.add(new Column(newColumnName, fieldSchema.getType(), fieldSchema.getComment(), fieldSchema.getProperties()));
                    }
                    else {
                        newDataColumns.add(fieldSchema);
                    }
                }

                return oldTable.withDataColumns(currentVersion, newDataColumns.build());
            });
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void dropColumn(String databaseName, String tableName, String columnName)
    {
        writeLock.lock();
        try {
            alterTable(databaseName, tableName, oldTable -> {
                verifyCanDropColumn(this, databaseName, tableName, columnName);
                if (oldTable.getColumn(columnName).isEmpty()) {
                    SchemaTableName name = new SchemaTableName(databaseName, tableName);
                    throw new ColumnNotFoundException(name, columnName);
                }

                ImmutableList.Builder<Column> newDataColumns = ImmutableList.builder();
                for (Column fieldSchema : oldTable.getDataColumns()) {
                    if (!fieldSchema.getName().equals(columnName)) {
                        newDataColumns.add(fieldSchema);
                    }
                }

                return oldTable.withDataColumns(currentVersion, newDataColumns.build());
            });
        }
        finally {
            writeLock.unlock();
        }
    }

    @GuardedBy("writeLock")
    private void alterTable(String databaseName, String tableName, Function<TableMetadata, TableMetadata> alterFunction)
    {
        requireNonNull(databaseName, "databaseName is null");
        requireNonNull(tableName, "tableName is null");

        Location tableMetadataDirectory = getTableMetadataDirectory(databaseName, tableName);

        TableMetadata oldTableSchema = readSchemaFile(TABLE, tableMetadataDirectory, tableCodec)
                .orElseThrow(() -> new TableNotFoundException(new SchemaTableName(databaseName, tableName)));
        checkVersion(oldTableSchema.getWriterVersion());

        TableMetadata newTableSchema = alterFunction.apply(oldTableSchema);
        if (oldTableSchema == newTableSchema) {
            return;
        }

        writeSchemaFile(TABLE, tableMetadataDirectory, tableCodec, newTableSchema, true);
    }

    @Override
    public void addPartitions(String databaseName, String tableName, List<PartitionWithStatistics> partitions)
    {
        writeLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");
            requireNonNull(tableName, "tableName is null");
            requireNonNull(partitions, "partitions is null");

            Table table = getRequiredTable(databaseName, tableName);

            TableType tableType = TableType.valueOf(table.getTableType());
            checkArgument(EnumSet.of(MANAGED_TABLE, EXTERNAL_TABLE).contains(tableType), "Invalid table type: %s", tableType);

            try {
                Map<Location, byte[]> schemaFiles = new LinkedHashMap<>();
                for (PartitionWithStatistics partitionWithStatistics : partitions) {
                    Partition partition = partitionWithStatistics.getPartition();
                    verifiedPartition(table, partition);
                    Location partitionMetadataDirectory = getPartitionMetadataDirectory(table, partition.getValues());
                    Location schemaPath = getSchemaFile(PARTITION, partitionMetadataDirectory);

                    if (fileSystem.directoryExists(schemaPath).orElse(false)) {
                        throw new TrinoException(HIVE_METASTORE_ERROR, "Partition already exists");
                    }
                    byte[] schemaJson = partitionCodec.toJsonBytes(new PartitionMetadata(table, partitionWithStatistics));
                    schemaFiles.put(schemaPath, schemaJson);
                }

                Set<Location> createdFiles = new LinkedHashSet<>();
                try {
                    for (Entry<Location, byte[]> entry : schemaFiles.entrySet()) {
                        try (OutputStream outputStream = fileSystem.newOutputFile(entry.getKey()).create()) {
                            createdFiles.add(entry.getKey());
                            outputStream.write(entry.getValue());
                        }
                        catch (IOException e) {
                            throw new TrinoException(HIVE_METASTORE_ERROR, "Could not write partition schema", e);
                        }
                    }
                }
                catch (Throwable e) {
                    try {
                        fileSystem.deleteFiles(createdFiles);
                    }
                    catch (IOException ex) {
                        if (!e.equals(ex)) {
                            e.addSuppressed(ex);
                        }
                    }
                    throw e;
                }
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, e);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @GuardedBy("lock")
    private void verifiedPartition(Table table, Partition partition)
    {
        Location partitionMetadataDirectory = getPartitionMetadataDirectory(table, partition.getValues());

        if (table.getTableType().equals(MANAGED_TABLE.name())) {
            if (!partitionMetadataDirectory.equals(Location.of(partition.getStorage().getLocation()))) {
                throw new TrinoException(HIVE_METASTORE_ERROR, "Partition directory must be " + partitionMetadataDirectory);
            }
        }
        else if (table.getTableType().equals(EXTERNAL_TABLE.name())) {
            try {
                Location externalLocation = Location.of(partition.getStorage().getLocation());
                if (!fileSystem.directoryExists(externalLocation).orElse(true)) {
                    throw new TrinoException(HIVE_METASTORE_ERROR, "External partition location does not exist");
                }
                if (externalLocation.toString().startsWith(catalogDirectory.toString())) {
                    throw new TrinoException(HIVE_METASTORE_ERROR, "External partition location cannot be inside the system metadata directory");
                }
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, "Could not validate external partition location", e);
            }
        }
        else {
            throw new TrinoException(NOT_SUPPORTED, "Partitions cannot be added to " + table.getTableType());
        }
    }

    @Override
    public void dropPartition(String databaseName, String tableName, List<String> partitionValues, boolean deleteData)
    {
        writeLock.lock();
        try {
            requireNonNull(databaseName, "databaseName is null");
            requireNonNull(tableName, "tableName is null");
            requireNonNull(partitionValues, "partitionValues is null");

            Optional<Table> tableReference = getTable(databaseName, tableName);
            if (tableReference.isEmpty()) {
                return;
            }
            Table table = tableReference.get();

            Location partitionMetadataDirectory = getPartitionMetadataDirectory(table, partitionValues);
            if (deleteData) {
                deleteDirectoryAndSchema(PARTITION, partitionMetadataDirectory);
            }
            else {
                deleteSchemaFile(PARTITION, partitionMetadataDirectory);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void alterPartition(String databaseName, String tableName, PartitionWithStatistics partitionWithStatistics)
    {
        writeLock.lock();
        try {
            Table table = getRequiredTable(databaseName, tableName);

            Partition partition = partitionWithStatistics.getPartition();
            verifiedPartition(table, partition);

            Location partitionMetadataDirectory = getPartitionMetadataDirectory(table, partition.getValues());
            writeSchemaFile(PARTITION, partitionMetadataDirectory, partitionCodec, new PartitionMetadata(table, partitionWithStatistics), true);
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void createRole(String role, String grantor)
    {
        writeLock.lock();
        try {
            Set<String> roles = new HashSet<>(listRoles());
            roles.add(role);
            writeFile("roles", getRolesFile(), rolesCodec, ImmutableList.copyOf(roles), true);
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void dropRole(String role)
    {
        writeLock.lock();
        try {
            Set<String> roles = new HashSet<>(listRoles());
            roles.remove(role);
            writeFile("roles", getRolesFile(), rolesCodec, ImmutableList.copyOf(roles), true);
            Set<RoleGrant> grants = listRoleGrantsSanitized();
            writeRoleGrantsFile(grants);
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public Set<String> listRoles()
    {
        readLock.lock();
        try {
            Set<String> roles = new HashSet<>();
            // Hive SQL standard assumes the admin role already exists, so until that is fixed always add it here
            roles.add("admin");
            readFile("roles", getRolesFile(), rolesCodec).ifPresent(roles::addAll);
            return ImmutableSet.copyOf(roles);
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public void grantRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
    {
        writeLock.lock();
        try {
            Set<String> existingRoles = listRoles();
            Set<RoleGrant> existingGrants = listRoleGrantsSanitized();
            Set<RoleGrant> modifiedGrants = new HashSet<>(existingGrants);
            for (HivePrincipal grantee : grantees) {
                for (String role : roles) {
                    checkArgument(existingRoles.contains(role), "Role does not exist: %s", role);
                    if (grantee.getType() == ROLE) {
                        checkArgument(existingRoles.contains(grantee.getName()), "Role does not exist: %s", grantee.getName());
                    }

                    RoleGrant grantWithAdminOption = new RoleGrant(grantee.toTrinoPrincipal(), role, true);
                    RoleGrant grantWithoutAdminOption = new RoleGrant(grantee.toTrinoPrincipal(), role, false);

                    if (adminOption) {
                        modifiedGrants.remove(grantWithoutAdminOption);
                        modifiedGrants.add(grantWithAdminOption);
                    }
                    else {
                        modifiedGrants.remove(grantWithAdminOption);
                        modifiedGrants.add(grantWithoutAdminOption);
                    }
                }
            }
            modifiedGrants = removeDuplicatedEntries(modifiedGrants);
            if (!existingGrants.equals(modifiedGrants)) {
                writeRoleGrantsFile(modifiedGrants);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void revokeRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
    {
        writeLock.lock();
        try {
            Set<RoleGrant> existingGrants = listRoleGrantsSanitized();
            Set<RoleGrant> modifiedGrants = new HashSet<>(existingGrants);
            for (HivePrincipal grantee : grantees) {
                for (String role : roles) {
                    RoleGrant grantWithAdminOption = new RoleGrant(grantee.toTrinoPrincipal(), role, true);
                    RoleGrant grantWithoutAdminOption = new RoleGrant(grantee.toTrinoPrincipal(), role, false);

                    if (modifiedGrants.contains(grantWithAdminOption) || modifiedGrants.contains(grantWithoutAdminOption)) {
                        if (adminOption) {
                            modifiedGrants.remove(grantWithAdminOption);
                            modifiedGrants.add(grantWithoutAdminOption);
                        }
                        else {
                            modifiedGrants.remove(grantWithAdminOption);
                            modifiedGrants.remove(grantWithoutAdminOption);
                        }
                    }
                }
            }
            modifiedGrants = removeDuplicatedEntries(modifiedGrants);
            if (!existingGrants.equals(modifiedGrants)) {
                writeRoleGrantsFile(modifiedGrants);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public Set<RoleGrant> listRoleGrants(HivePrincipal principal)
    {
        readLock.lock();
        try {
            ImmutableSet.Builder<RoleGrant> result = ImmutableSet.builder();
            if (principal.getType() == USER) {
                result.add(new RoleGrant(principal.toTrinoPrincipal(), PUBLIC_ROLE_NAME, false));
                if (ADMIN_USERS.contains(principal.getName())) {
                    result.add(new RoleGrant(principal.toTrinoPrincipal(), ADMIN_ROLE_NAME, true));
                }
            }
            result.addAll(listRoleGrantsSanitized().stream()
                    .filter(grant -> HivePrincipal.from(grant.getGrantee()).equals(principal))
                    .collect(toSet()));
            return result.build();
        }
        finally {
            readLock.unlock();
        }
    }

    @GuardedBy("lock")
    private Set<RoleGrant> listRoleGrantsSanitized()
    {
        Set<RoleGrant> grants = readRoleGrantsFile();
        Set<String> existingRoles = listRoles();
        return removeDuplicatedEntries(removeNonExistingRoles(grants, existingRoles));
    }

    private static Set<RoleGrant> removeDuplicatedEntries(Set<RoleGrant> grants)
    {
        Map<RoleGrantee, RoleGrant> map = new HashMap<>();
        for (RoleGrant grant : grants) {
            RoleGrantee tuple = new RoleGrantee(grant.getRoleName(), HivePrincipal.from(grant.getGrantee()));
            map.merge(tuple, grant, (first, second) -> first.isGrantable() ? first : second);
        }
        return ImmutableSet.copyOf(map.values());
    }

    private static Set<RoleGrant> removeNonExistingRoles(Set<RoleGrant> grants, Set<String> existingRoles)
    {
        ImmutableSet.Builder<RoleGrant> result = ImmutableSet.builder();
        for (RoleGrant grant : grants) {
            if (!existingRoles.contains(grant.getRoleName())) {
                continue;
            }
            HivePrincipal grantee = HivePrincipal.from(grant.getGrantee());
            if (grantee.getType() == ROLE && !existingRoles.contains(grantee.getName())) {
                continue;
            }
            result.add(grant);
        }
        return result.build();
    }

    @GuardedBy("lock")
    private Set<RoleGrant> readRoleGrantsFile()
    {
        return readFile("roleGrants", getRoleGrantsFile(), roleGrantsCodec).orElse(ImmutableList.of()).stream()
                .map(HiveRoleGrant::toRoleGrant)
                .collect(toImmutableSet());
    }

    @GuardedBy("writeLock")
    private void writeRoleGrantsFile(Set<RoleGrant> roleGrants)
    {
        writeFile("roleGrants", getRoleGrantsFile(), roleGrantsCodec, roleGrants.stream()
                .map(HiveRoleGrant::fromRoleGrant)
                .collect(toImmutableList()), true);
    }

    @GuardedBy("lock")
    private Optional<List<String>> getAllPartitionNames(String databaseName, String tableName)
    {
        requireNonNull(databaseName, "databaseName is null");
        requireNonNull(tableName, "tableName is null");

        Optional<Table> tableReference = getTable(databaseName, tableName);
        if (tableReference.isEmpty()) {
            return Optional.empty();
        }
        Table table = tableReference.get();

        Location tableMetadataDirectory = getTableMetadataDirectory(table);

        List<List<String>> partitions = listPartitions(tableMetadataDirectory, table.getPartitionColumns());

        ImmutableList.Builder<String> partitionNames = ImmutableList.builder();
        for (List<String> partitionValues : partitions) {
            String partitionName = makePartitionName(table.getPartitionColumns(), ImmutableList.copyOf(partitionValues));
            if (isValidPartition(table, partitionName)) {
                partitionNames.add(partitionName);
            }
        }

        return Optional.of(partitionNames.build());
    }

    @GuardedBy("lock")
    private boolean isValidPartition(Table table, String partitionName)
    {
        Location location = getSchemaFile(PARTITION, getPartitionMetadataDirectory(table, partitionName));
        try {
            return fileSystem.newInputFile(location).exists();
        }
        catch (IOException e) {
            return false;
        }
    }

    @GuardedBy("lock")
    private List<List<String>> listPartitions(Location directory, List<io.trino.metastore.Column> partitionColumns)
    {
        if (partitionColumns.isEmpty()) {
            return ImmutableList.of();
        }

        try {
            List<List<String>> partitionValues = new ArrayList<>();
            FileIterator iterator = fileSystem.listFiles(directory);
            while (iterator.hasNext()) {
                Location location = iterator.next().location();
                String path = location.toString().substring(directory.toString().length());

                if (path.startsWith("/")) {
                    path = path.substring(1);
                }

                if (!path.endsWith("/" + TRINO_SCHEMA_FILE_NAME_SUFFIX)) {
                    continue;
                }
                path = path.substring(0, path.length() - TRINO_SCHEMA_FILE_NAME_SUFFIX.length() - 1);

                List<String> values = toPartitionValues(path);
                if (values.size() == partitionColumns.size()) {
                    partitionValues.add(values);
                }
            }
            return partitionValues;
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, "Error listing partition directories", e);
        }
    }

    @Override
    public Optional<Partition> getPartition(Table table, List<String> partitionValues)
    {
        readLock.lock();
        try {
            requireNonNull(table, "table is null");
            requireNonNull(partitionValues, "partitionValues is null");

            Location partitionDirectory = getPartitionMetadataDirectory(table, partitionValues);
            return readSchemaFile(PARTITION, partitionDirectory, partitionCodec)
                    .map(partitionMetadata -> partitionMetadata.toPartition(table.getDatabaseName(), table.getTableName(), partitionValues, partitionDirectory.toString()));
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public Optional<List<String>> getPartitionNamesByFilter(
            String databaseName,
            String tableName,
            List<String> columnNames,
            TupleDomain<String> partitionKeysFilter)
    {
        readLock.lock();
        try {
            return getAllPartitionNames(databaseName, tableName);
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public Map<String, Optional<Partition>> getPartitionsByNames(Table table, List<String> partitionNames)
    {
        readLock.lock();
        try {
            ImmutableMap.Builder<String, Optional<Partition>> builder = ImmutableMap.builder();
            for (String partitionName : partitionNames) {
                List<String> partitionValues = toPartitionValues(partitionName);
                builder.put(partitionName, getPartition(table, partitionValues));
            }
            return builder.buildOrThrow();
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public Set<HivePrivilegeInfo> listTablePrivileges(String databaseName, String tableName, Optional<String> tableOwner, Optional<HivePrincipal> principal)
    {
        readLock.lock();
        try {
            Table table = getRequiredTable(databaseName, tableName);
            Location permissionsDirectory = getPermissionsDirectory(table);
            if (principal.isEmpty()) {
                Builder<HivePrivilegeInfo> privileges = ImmutableSet.<HivePrivilegeInfo>builder()
                        .addAll(readAllPermissions(permissionsDirectory));
                tableOwner.ifPresent(owner -> privileges.add(new HivePrivilegeInfo(OWNERSHIP, true, new HivePrincipal(USER, owner), new HivePrincipal(USER, owner))));
                return privileges.build();
            }
            ImmutableSet.Builder<HivePrivilegeInfo> result = ImmutableSet.builder();
            if (principal.get().getType() == USER && table.getOwner().orElseThrow().equals(principal.get().getName())) {
                result.add(new HivePrivilegeInfo(OWNERSHIP, true, principal.get(), principal.get()));
            }
            result.addAll(readPermissionsFile(getPermissionsPath(permissionsDirectory, principal.get())));
            return result.build();
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public void grantTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
    {
        writeLock.lock();
        try {
            setTablePrivileges(
                    grantee,
                    databaseName,
                    tableName,
                    privileges.stream()
                            .map(privilege -> new HivePrivilegeInfo(privilege, grantOption, grantor, grantee))
                            .collect(toImmutableList()));
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void revokeTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
    {
        writeLock.lock();
        try {
            Set<HivePrivilegeInfo> currentPrivileges = listTablePrivileges(databaseName, tableName, Optional.of(tableOwner), Optional.of(grantee));
            Set<HivePrivilegeInfo> privilegesToRemove = privileges.stream()
                    .map(p -> new HivePrivilegeInfo(p, grantOption, grantor, grantee))
                    .collect(toImmutableSet());

            setTablePrivileges(grantee, databaseName, tableName, Sets.difference(currentPrivileges, privilegesToRemove));
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public boolean functionExists(String databaseName, String functionName, String signatureToken)
    {
        readLock.lock();
        try {
            Location directory = getFunctionsDirectory(databaseName);
            Location file = getFunctionFile(directory, functionName, signatureToken);
            try {
                return fileSystem.newInputFile(file).exists();
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, e);
            }
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public Collection<LanguageFunction> getAllFunctions(String databaseName)
    {
        readLock.lock();
        try {
            return getFunctions(databaseName, Optional.empty());
        }
        finally {
            readLock.unlock();
        }
    }

    @Override
    public Collection<LanguageFunction> getFunctions(String databaseName, String functionName)
    {
        readLock.lock();
        try {
            return getFunctions(databaseName, Optional.of(functionName));
        }
        finally {
            readLock.unlock();
        }
    }

    @GuardedBy("lock")
    private Collection<LanguageFunction> getFunctions(String databaseName, Optional<String> functionName)
    {
        ImmutableList.Builder<LanguageFunction> functions = ImmutableList.builder();
        Location directory = getFunctionsDirectory(databaseName);
        try {
            FileIterator iterator = fileSystem.listFiles(directory);
            while (iterator.hasNext()) {
                Location location = iterator.next().location();
                List<String> parts = Splitter.on('=').splitToList(location.fileName());
                if (parts.size() != 2) {
                    continue;
                }

                String name = unescapePathName(parts.getFirst());
                if (functionName.isPresent() && !name.equals(functionName.get())) {
                    continue;
                }

                readFile("function", location, functionCodec).ifPresent(functions::add);
            }
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
        return functions.build();
    }

    @Override
    public void createFunction(String databaseName, String functionName, LanguageFunction function)
    {
        writeLock.lock();
        try {
            Location directory = getFunctionsDirectory(databaseName);
            Location file = getFunctionFile(directory, functionName, function.signatureToken());
            byte[] json = functionCodec.toJsonBytes(function);

            try {
                if (fileSystem.newInputFile(file).exists()) {
                    throw new TrinoException(ALREADY_EXISTS, "Function already exists");
                }
                try (OutputStream outputStream = fileSystem.newOutputFile(file).create()) {
                    outputStream.write(json);
                }
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, "Could not write function", e);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void replaceFunction(String databaseName, String functionName, LanguageFunction function)
    {
        writeLock.lock();
        try {
            Location directory = getFunctionsDirectory(databaseName);
            Location file = getFunctionFile(directory, functionName, function.signatureToken());
            byte[] json = functionCodec.toJsonBytes(function);

            try {
                fileSystem.newOutputFile(file).createOrOverwrite(json);
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, "Could not write function", e);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @Override
    public void dropFunction(String databaseName, String functionName, String signatureToken)
    {
        writeLock.lock();
        try {
            Location directory = getFunctionsDirectory(databaseName);
            Location file = getFunctionFile(directory, functionName, signatureToken);
            try {
                if (!fileSystem.newInputFile(file).exists()) {
                    throw new TrinoException(NOT_FOUND, "Function not found");
                }
                fileSystem.deleteFile(file);
            }
            catch (IOException e) {
                throw new TrinoException(HIVE_METASTORE_ERROR, e);
            }
        }
        finally {
            writeLock.unlock();
        }
    }

    @GuardedBy("writeLock")
    private void setTablePrivileges(
            HivePrincipal grantee,
            String databaseName,
            String tableName,
            Collection<HivePrivilegeInfo> privileges)
    {
        requireNonNull(grantee, "grantee is null");
        requireNonNull(databaseName, "databaseName is null");
        requireNonNull(tableName, "tableName is null");
        requireNonNull(privileges, "privileges is null");

        try {
            Table table = getRequiredTable(databaseName, tableName);

            Location permissionsDirectory = getPermissionsDirectory(table);

            fileSystem.createDirectory(permissionsDirectory);

            Location permissionFilePath = getPermissionsPath(permissionsDirectory, grantee);
            List<PermissionMetadata> permissions = privileges.stream()
                    .map(hivePrivilegeInfo -> new PermissionMetadata(hivePrivilegeInfo.getHivePrivilege(), hivePrivilegeInfo.isGrantOption(), grantee))
                    .collect(toList());
            writeFile("permissions", permissionFilePath, permissionsCodec, permissions, true);
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
    }

    @GuardedBy("writeLock")
    private void deleteTablePrivileges(Table table)
    {
        try {
            Location permissionsDirectory = getPermissionsDirectory(table);
            fileSystem.deleteDirectory(permissionsDirectory);
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, "Could not delete table permissions", e);
        }
    }

    @GuardedBy("lock")
    private Set<HivePrivilegeInfo> readPermissionsFile(Location permissionFilePath)
    {
        return readFile("permissions", permissionFilePath, permissionsCodec).orElse(ImmutableList.of()).stream()
                .map(PermissionMetadata::toHivePrivilegeInfo)
                .collect(toImmutableSet());
    }

    @GuardedBy("lock")
    private Set<HivePrivilegeInfo> readAllPermissions(Location permissionsDirectory)
    {
        try {
            ImmutableSet.Builder<HivePrivilegeInfo> permissions = ImmutableSet.builder();
            FileIterator iterator = fileSystem.listFiles(permissionsDirectory);
            while (iterator.hasNext()) {
                Location location = iterator.next().location();
                if (!location.fileName().startsWith(".")) {
                    permissions.addAll(readPermissionsFile(location));
                }
            }
            return permissions.build();
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
    }

    @GuardedBy("writeLock")
    private void deleteDirectoryAndSchema(SchemaType type, Location metadataDirectory)
    {
        try {
            Location schemaPath = getSchemaFile(type, metadataDirectory);
            if (!fileSystem.newInputFile(schemaPath).exists()) {
                // if there is no schema file, assume this is not a database, partition or table
                return;
            }

            // Delete the schema file first, so it can never exist after the directory is deleted.
            // (For cases when the schema file isn't in the metadata directory.)
            deleteSchemaFile(type, metadataDirectory);

            fileSystem.deleteDirectory(metadataDirectory);
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, e);
        }
    }

    private void checkVersion(Optional<String> writerVersion)
    {
        if (writerVersion.isPresent() && writerVersion.get().equals(currentVersion)) {
            return;
        }
        if (versionCompatibility == UNSAFE_ASSUME_COMPATIBILITY) {
            return;
        }
        throw new RuntimeException(format(
                "The metadata file was written with %s while current version is %s. " +
                        "File metastore provides no compatibility for metadata written with a different version. " +
                        "You can disable this check by setting '%s=%s' configuration property.",
                writerVersion
                        .map(version -> "version " + version)
                        .orElse("unknown version"),
                currentVersion,
                VERSION_COMPATIBILITY_CONFIG,
                UNSAFE_ASSUME_COMPATIBILITY));
    }

    @GuardedBy("lock")
    private <T> Optional<T> readSchemaFile(SchemaType type, Location metadataDirectory, JsonCodec<T> codec)
    {
        return readFile(type + " schema", getSchemaFile(type, metadataDirectory), codec);
    }

    @GuardedBy("lock")
    private <T> Optional<T> readFile(String type, Location file, JsonCodec<T> codec)
    {
        try {
            try (InputStream inputStream = fileSystem.newInputFile(file).newStream()) {
                return Optional.of(codec.fromJson(inputStream));
            }
        }
        catch (Exception e) {
            if (getCausalChain(e).stream().anyMatch(FileNotFoundException.class::isInstance)) {
                return Optional.empty();
            }
            throw new TrinoException(HIVE_METASTORE_ERROR, "Could not read %s from %s".formatted(type, file), e);
        }
    }

    @GuardedBy("writeLock")
    private <T> void writeSchemaFile(SchemaType type, Location directory, JsonCodec<T> codec, T value, boolean overwrite)
    {
        writeFile(type + " schema", getSchemaFile(type, directory), codec, value, overwrite);
    }

    @GuardedBy("writeLock")
    private <T> void writeFile(String type, Location location, JsonCodec<T> codec, T value, boolean overwrite)
    {
        try {
            byte[] json = codec.toJsonBytes(value);

            TrinoOutputFile output = fileSystem.newOutputFile(location);
            if (overwrite) {
                output.createOrOverwrite(json);
            }
            else {
                // best-effort exclusive and atomic creation
                if (fileSystem.newInputFile(location).exists()) {
                    throw new TrinoException(HIVE_METASTORE_ERROR, type + " file already exists");
                }
                try {
                    output.createExclusive(json);
                }
                catch (UnsupportedOperationException _) {
                    // fall back to non-exclusive creation, relying on the write lock and above exists check
                    try (OutputStream out = output.create()) {
                        out.write(json);
                    }
                }
            }
        }
        catch (Exception e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, "Could not write " + type, e);
        }
    }

    @GuardedBy("writeLock")
    private void renameSchemaFile(SchemaType type, Location oldMetadataDirectory, Location newMetadataDirectory)
    {
        try {
            fileSystem.renameFile(getSchemaFile(type, oldMetadataDirectory), getSchemaFile(type, newMetadataDirectory));
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, "Could not rename " + type + " schema", e);
        }
    }

    @GuardedBy("writeLock")
    private void deleteSchemaFile(SchemaType type, Location metadataDirectory)
    {
        try {
            fileSystem.deleteFile(getSchemaFile(type, metadataDirectory));
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_METASTORE_ERROR, "Could not delete " + type + " schema", e);
        }
    }

    private Location getDatabaseMetadataDirectory(String databaseName)
    {
        return catalogDirectory.appendPath(escapeSchemaName(databaseName));
    }

    private Location getFunctionsDirectory(String databaseName)
    {
        return getDatabaseMetadataDirectory(databaseName).appendPath(TRINO_FUNCTIONS_DIRECTORY_NAME);
    }

    private Location getTableMetadataDirectory(Table table)
    {
        return getTableMetadataDirectory(table.getDatabaseName(), table.getTableName());
    }

    private Location getTableMetadataDirectory(String databaseName, String tableName)
    {
        return getDatabaseMetadataDirectory(databaseName).appendPath(escapeTableName(tableName));
    }

    private Location getPartitionMetadataDirectory(Table table, List<String> values)
    {
        String partitionName = makePartitionName(table.getPartitionColumns(), values);
        return getPartitionMetadataDirectory(table, partitionName);
    }

    private Location getPartitionMetadataDirectory(Table table, String partitionName)
    {
        return getPartitionMetadataDirectory(table.getDatabaseName(), table.getTableName(), partitionName);
    }

    private Location getPartitionMetadataDirectory(String databaseName, String tableName, String partitionName)
    {
        return getTableMetadataDirectory(databaseName, tableName).appendPath(partitionName);
    }

    private Location getPermissionsDirectory(Table table)
    {
        return getTableMetadataDirectory(table).appendPath(TRINO_PERMISSIONS_DIRECTORY_NAME);
    }

    private static Location getPermissionsPath(Location permissionsDirectory, HivePrincipal grantee)
    {
        String granteeType = grantee.getType().toString().toLowerCase(Locale.US);
        return permissionsDirectory.appendPath(granteeType + "_" + grantee.getName());
    }

    private Location getRolesFile()
    {
        return catalogDirectory.appendPath(ROLES_FILE_NAME);
    }

    private Location getRoleGrantsFile()
    {
        return catalogDirectory.appendPath(ROLE_GRANTS_FILE_NAME);
    }

    private static Location getSchemaFile(SchemaType type, Location metadataDirectory)
    {
        if (type == DATABASE) {
            String path = metadataDirectory.toString();
            if (path.endsWith("/")) {
                path = path.substring(0, path.length() - 1);
            }
            checkArgument(!path.isEmpty(), "Can't use root directory as database path: %s", metadataDirectory);
            int index = path.lastIndexOf('/');
            if (index >= 0) {
                path = path.substring(0, index + 1) + "." + path.substring(index + 1);
            }
            else {
                path = "." + path;
            }
            return Location.of(path).appendSuffix(TRINO_SCHEMA_FILE_NAME_SUFFIX);
        }
        return metadataDirectory.appendPath(TRINO_SCHEMA_FILE_NAME_SUFFIX);
    }

    private static Location getFunctionFile(Location directory, String functionName, String signatureToken)
    {
        return directory.appendPath("%s=%s".formatted(
                escapePathName(functionName),
                sha256().hashUnencodedChars(signatureToken)));
    }

    private static PartitionStatistics toHivePartitionStatistics(Map<String, String> parameters, Map<String, ColumnStatistics> columnStatistics)
    {
        HiveBasicStatistics basicStatistics = getHiveBasicStatistics(parameters);
        Map<String, HiveColumnStatistics> hiveColumnStatistics = columnStatistics.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, column -> column.getValue().toHiveColumnStatistics(basicStatistics)));
        return new PartitionStatistics(basicStatistics, hiveColumnStatistics);
    }

    private static Map<String, ColumnStatistics> fromHiveColumnStats(Map<String, HiveColumnStatistics> columnStatistics)
    {
        return columnStatistics.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> fromHiveColumnStatistics(entry.getValue())));
    }

    private static Map<String, HiveColumnStatistics> toHiveColumnStats(Set<String> columnNames, Map<String, String> partitionMetadata, Map<String, ColumnStatistics> columnStatistics)
    {
        HiveBasicStatistics basicStatistics = getHiveBasicStatistics(partitionMetadata);
        return columnStatistics.entrySet().stream()
                .filter(entry -> columnNames.contains(entry.getKey()))
                .collect(toImmutableMap(Entry::getKey, entry -> entry.getValue().toHiveColumnStatistics(basicStatistics)));
    }

    private record RoleGrantee(String role, HivePrincipal grantee)
    {
        private RoleGrantee
        {
            requireNonNull(role, "role is null");
            requireNonNull(grantee, "grantee is null");
        }
    }

    // Visible to allow import into this file
    enum SchemaType
    {
        DATABASE, TABLE, PARTITION;

        @Override
        public String toString()
        {
            return name().toLowerCase(ENGLISH);
        }
    }
}
