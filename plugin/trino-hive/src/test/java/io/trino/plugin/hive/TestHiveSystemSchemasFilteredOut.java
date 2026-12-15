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
package io.trino.plugin.hive;

import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.Table;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.PrincipalType;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.spi.transaction.IsolationLevel.READ_UNCOMMITTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
final class TestHiveSystemSchemasFilteredOut
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder().build();
    }

    @Test
    void testHiveSystemSchemasFilteredOut()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        try {
            metastore.createDatabase(Database.builder()
                    .setDatabaseName("sys")
                    .setOwnerName(Optional.of("public"))
                    .setOwnerType(Optional.of(PrincipalType.ROLE))
                    .build());
            metastore.createTable(
                    Table.builder()
                            .setDatabaseName("sys")
                            .setTableName("version")
                            .setOwner(Optional.of("hive"))
                            .setTableType("MANAGED_TABLE")
                            .setDataColumns(List.of(new Column("ver_id", HiveType.HIVE_LONG, Optional.empty(), Map.of())))
                            .withStorage(storage -> storage
                                    .setStorageFormat(HiveStorageFormat.ORC.toStorageFormat())
                                    .setLocation("local:///hive/sys/version"))
                            .build(),
                    NO_PRIVILEGES);

            metastore.createDatabase(Database.builder()
                    .setDatabaseName("information_schema")
                    .setOwnerName(Optional.of("public"))
                    .setOwnerType(Optional.of(PrincipalType.ROLE))
                    .build());
            metastore.createTable(
                    Table.builder()
                            .setDatabaseName("information_schema")
                            .setTableName("column_privileges")
                            .setOwner(Optional.of("hive"))
                            .setTableType("MANAGED_TABLE")
                            .setDataColumns(List.of(new Column("is_updatable", HiveType.HIVE_STRING, Optional.empty(), Map.of())))
                            .withStorage(storage -> storage
                                    .setStorageFormat(HiveStorageFormat.ORC.toStorageFormat())
                                    .setLocation("local:///hive/information_schema/column_privileges"))
                            .build(),
                    NO_PRIVILEGES);

            // Verify HiveMetadata itself filters out Hive's sys and information_schema databases (not just Trino's information_schema override)
            HiveConnector connector = (HiveConnector) getDistributedQueryRunner().getCoordinator().getConnector("hive");
            var transaction = connector.beginTransaction(READ_UNCOMMITTED, true, true);
            try {
                ConnectorMetadata metadata = connector.getMetadata(getSession().toConnectorSession(), transaction);
                ConnectorSession connectorSession = getSession().toConnectorSession();
                assertThat(metadata.listSchemaNames(connectorSession))
                        .contains(getSession().getSchema().orElseThrow())
                        .doesNotContain("sys", "information_schema");
                assertThat(metadata.schemaExists(connectorSession, "sys")).isFalse();
                assertThat(metadata.schemaExists(connectorSession, "information_schema")).isFalse();
            }
            finally {
                connector.rollback(transaction);
            }

            assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet())
                    .contains("information_schema", getSession().getSchema().orElseThrow())
                    .doesNotContain("sys");
            assertQueryFails("SHOW TABLES FROM sys", ".*Schema 'sys' does not exist");
            assertQueryFails("DESCRIBE sys.version", ".*Schema 'sys' does not exist");
            assertQueryFails("SELECT * FROM sys.version", ".*Schema 'sys' does not exist");
            assertQueryReturnsEmptyResult("SELECT table_name FROM information_schema.tables WHERE table_schema = 'sys'");
            assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = 'sys'");

            assertThat(computeActual("SHOW TABLES FROM information_schema").getOnlyColumnAsSet())
                    .contains("tables", "columns")
                    .doesNotContain("column_privileges");
            assertQueryFails("DESCRIBE information_schema.column_privileges", ".*Table 'hive.information_schema.column_privileges' does not exist");
            assertQueryFails("SELECT * FROM information_schema.column_privileges", ".*Table 'hive.information_schema.column_privileges' does not exist");
            assertQueryReturnsEmptyResult("SELECT table_name FROM information_schema.tables WHERE table_schema = 'information_schema' AND table_name = 'column_privileges'");
            assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = 'information_schema' AND table_name = 'column_privileges'");
        }
        finally {
            if (metastore.getTable("sys", "version").isPresent()) {
                metastore.dropTable("sys", "version", false);
            }
            if (metastore.getDatabase("sys").isPresent()) {
                metastore.dropDatabase("sys", false);
            }
            if (metastore.getTable("information_schema", "column_privileges").isPresent()) {
                metastore.dropTable("information_schema", "column_privileges", false);
            }
            if (metastore.getDatabase("information_schema").isPresent()) {
                metastore.dropDatabase("information_schema", false);
            }
        }
    }
}
