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
package io.trino.plugin.iceberg.catalog.hms;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import io.airlift.log.Logger;
import io.trino.annotation.NotThreadSafe;
import io.trino.hive.thrift.metastore.MetaException;
import io.trino.metastore.AcidTransactionOwner;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Table;
import io.trino.metastore.cache.CachingHiveMetastore;
import io.trino.plugin.hive.metastore.MetastoreUtil;
import io.trino.plugin.hive.metastore.thrift.ThriftMetastore;
import io.trino.plugin.iceberg.encryption.EncryptionManagerFactory;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.TableNotFoundException;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;

import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.plugin.hive.metastore.thrift.ThriftMetastoreUtil.fromMetastoreApiTable;
import static io.trino.plugin.iceberg.IcebergTableName.tableNameFrom;
import static io.trino.plugin.iceberg.IcebergUtil.fixBrokenMetadataLocation;
import static java.lang.Boolean.parseBoolean;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.BaseMetastoreTableOperations.METADATA_LOCATION_PROP;
import static org.apache.iceberg.BaseMetastoreTableOperations.PREVIOUS_METADATA_LOCATION_PROP;
import static org.apache.iceberg.TableProperties.CURRENT_SNAPSHOT_ID;
import static org.apache.iceberg.TableProperties.CURRENT_SNAPSHOT_TIMESTAMP;
import static org.apache.iceberg.TableProperties.HIVE_LOCK_ENABLED;

@NotThreadSafe
public class HiveMetastoreTableOperations
        extends AbstractMetastoreTableOperations
{
    private static final Logger log = Logger.get(HiveMetastoreTableOperations.class);
    // Prefix shared by both HiveAlterHandler rejections of the conditional update (HIVE-26882, HIVE-28121)
    private static final String CONCURRENT_MODIFICATION_MESSAGE_PREFIX = "The table has been modified. The parameter value for key '" + METADATA_LOCATION_PROP + "' is";

    private final ThriftMetastore thriftMetastore;
    private final boolean lockingEnabled;

    public HiveMetastoreTableOperations(
            FileIO fileIo,
            CachingHiveMetastore metastore,
            ThriftMetastore thriftMetastore,
            boolean lockingEnabled,
            ConnectorSession session,
            String database,
            String table,
            Optional<String> owner,
            Optional<String> location,
            EncryptionManagerFactory encryptionManagerFactory)
    {
        super(fileIo, metastore, session, database, table, owner, location, encryptionManagerFactory);
        this.thriftMetastore = requireNonNull(thriftMetastore, "thriftMetastore is null");
        this.lockingEnabled = lockingEnabled;
    }

    @Override
    protected void commitToExistingTable(TableMetadata base, TableMetadata metadata)
    {
        Table currentTable = getTable();
        commitTableUpdate(currentTable, metadata, (table, newMetadataLocation) -> Table.builder(table)
                .apply(builder -> updateMetastoreTable(builder, metadata, newMetadataLocation, Optional.of(currentMetadataLocation)))
                .build());
    }

    @Override
    protected final void commitMaterializedView(TableMetadata base, TableMetadata metadata)
    {
        Table materializedView = getTable(database, tableNameFrom(tableName));
        commitTableUpdate(materializedView, metadata, (table, newMetadataLocation) -> {
            if (materializedViewCommitData.isPresent()) {
                table = Table.builder(table)
                        .setParameters(materializedViewCommitData.get().parameters())
                        .setViewOriginalText(Optional.of(materializedViewCommitData.get().viewOriginalText()))
                        .build();
            }
            return Table.builder(table)
                    .apply(builder -> builder
                            .setParameter(METADATA_LOCATION_PROP, newMetadataLocation)
                            .setParameter(PREVIOUS_METADATA_LOCATION_PROP, currentMetadataLocation)
                            .setParameter(CURRENT_SNAPSHOT_ID, String.valueOf(metadata.currentSnapshot().snapshotId()))
                            .setParameter(CURRENT_SNAPSHOT_TIMESTAMP, String.valueOf(metadata.currentSnapshot().timestampMillis())))
                    .build();
        });
    }

    private void commitTableUpdate(Table table, TableMetadata metadata, BiFunction<Table, String, Table> tableUpdateFunction)
    {
        String newMetadataLocation = writeNewMetadata(metadata, version.orElseThrow() + 1);

        boolean lockingEnabled = parseBoolean(table.getParameters().getOrDefault(HIVE_LOCK_ENABLED, Boolean.toString(this.lockingEnabled)));
        HiveLock hiveLock = lockingEnabled ? new ThriftMetastoreLock(table) : new NoLock();
        hiveLock.acquire();

        try {
            Table currentTable = fromMetastoreApiTable(thriftMetastore.getTable(database, table.getTableName())
                    .orElseThrow(() -> new TableNotFoundException(getSchemaTableName())));

            checkState(currentMetadataLocation != null, "No current metadata location for existing table");
            String metadataLocation = fixBrokenMetadataLocation(currentTable.getParameters().get(METADATA_LOCATION_PROP));
            if (!currentMetadataLocation.equals(metadataLocation)) {
                // Iceberg retries CommitFailedException, and each retry would read the same outdated table from the shared cache.
                // Retrying on the current table could commit results computed from the outdated one, so fail without a retry.
                if (metastore.invalidateSharedTableIf(
                        database,
                        table.getTableName(),
                        cached -> currentMetadataLocation.equals(fixBrokenMetadataLocation(cached.getParameters().get(METADATA_LOCATION_PROP))))) {
                    throw new ValidationException("Table %s has changed since the query read it, run the query again", getSchemaTableName());
                }
                throw new CommitFailedException(
                        "Metadata location [%s] is not same as table metadata location [%s] for %s",
                        currentMetadataLocation,
                        metadataLocation,
                        getSchemaTableName());
            }

            Table updatedTable = tableUpdateFunction.apply(currentTable, newMetadataLocation);

            // Passing environment context causes redundant operations if Hive locking is enabled
            Map<String, String> environmentContext = lockingEnabled ? ImmutableMap.of() : environmentContext(metadataLocation);

            // todo privileges should not be replaced for an alter
            PrincipalPrivileges privileges = currentTable.getOwner().map(MetastoreUtil::buildInitialPrivilegeSet).orElse(NO_PRIVILEGES);
            try {
                metastore.replaceTable(table.getDatabaseName(), table.getTableName(), updatedTable, privileges, environmentContext);
            }
            catch (RuntimeException e) {
                checkExistingTableCommit(metadataLocation, newMetadataLocation, isConcurrentModificationRejection(e), e);
            }
        }
        finally {
            hiveLock.release();
        }

        shouldRefresh = true;
    }

    @VisibleForTesting
    static boolean isConcurrentModificationRejection(Throwable throwable)
    {
        return Throwables.getCausalChain(throwable).stream()
                .anyMatch(cause -> cause instanceof MetaException && cause.getMessage() != null && cause.getMessage().contains(CONCURRENT_MODIFICATION_MESSAGE_PREFIX));
    }

    private static Map<String, String> environmentContext(String metadataLocation)
    {
        if (metadataLocation == null) {
            return ImmutableMap.of();
        }
        return ImmutableMap.<String, String>builder()
                .put("expected_parameter_key", "metadata_location")
                .put("expected_parameter_value", metadataLocation)
                .buildOrThrow();
    }

    private class ThriftMetastoreLock
            implements HiveLock
    {
        private long lockId;

        private final Table table;

        public ThriftMetastoreLock(Table table)
        {
            this.table = requireNonNull(table, "table is null");
        }

        @Override
        public void acquire()
        {
            lockId = thriftMetastore.acquireTableExclusiveLock(
                    new AcidTransactionOwner(session.getUser()),
                    session.getQueryId(),
                    table.getDatabaseName(),
                    table.getTableName());
        }

        @Override
        public void release()
        {
            try {
                thriftMetastore.releaseTableLock(lockId);
            }
            catch (RuntimeException e) {
                // Release lock step has failed. Not throwing this exception, after commit has already succeeded.
                // So, that underlying iceberg API will not do the metadata cleanup, otherwise table will be in unusable state.
                // If configured and supported, the unreleased lock will be automatically released by the metastore after not hearing a heartbeat for a while,
                // or otherwise it might need to be manually deleted from the metastore backend storage.
                log.error(e, "Failed to release lock %s when committing to table %s", lockId, table.getTableName());
            }
        }
    }

    // HIVE-26882 requires HMS client 2 or later. Our HMS client is based on version 3.
    private static class NoLock
            implements HiveLock
    {
        @Override
        public void acquire() {}

        @Override
        public void release() {}
    }

    private interface HiveLock
    {
        void acquire();

        void release();
    }
}
