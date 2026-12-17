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

import com.google.common.collect.ImmutableMap;
import io.airlift.http.server.testing.TestingHttpServer;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.plugin.iceberg.IcebergQueryRunner;
import io.trino.plugin.iceberg.TestingFileMetastoreKeyManagementClient;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.TrinoCatalogFactory;
import io.trino.plugin.iceberg.encryption.DefaultEncryptionManagerFactory;
import io.trino.plugin.iceberg.encryption.EncryptionManagerFactory;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.rest.DelegatingRestSessionCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.getConnectorService;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.util.EncryptedFileTestUtils.createEncryptionManager;
import static io.trino.plugin.iceberg.util.EncryptedFileTestUtils.createTestRecords;
import static io.trino.plugin.iceberg.util.EncryptedFileTestUtils.writeEncryptedDataFile;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.ENCRYPTION_TABLE_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * REST-catalog counterpart of BaseIcebergEncryptionFlociTest. Verifies that tables
 * declaring an encryption key (table-level encryption) are read through an
 * EncryptingFileIO wired by TrinoRestCatalog, without any external services:
 * the REST catalog backend is an in-process JdbcCatalog behind a DelegatingRestSessionCatalog,
 * and the KMS is a pass-through test client.
 */
@TestInstance(PER_CLASS)
final class TestIcebergRestCatalogEncryption
        extends AbstractTestQueryFramework
{
    private static final Schema TABLE_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "age", Types.IntegerType.get()));

    private static final String TEST_KEY_ID = "test-key-id";
    private static final TestingFileMetastoreKeyManagementClient KMS_CLIENT = new TestingFileMetastoreKeyManagementClient();

    private Path warehouseLocation;
    private JdbcCatalog backend;
    private TrinoCatalog catalog;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        warehouseLocation = Files.createTempDirectory(null);
        closeAfterClass(() -> deleteRecursively(warehouseLocation, ALLOW_INSECURE));

        backend = closeAfterClass((JdbcCatalog) RestCatalogTestUtils.backendCatalog(warehouseLocation));

        DelegatingRestSessionCatalog delegatingCatalog = DelegatingRestSessionCatalog.builder()
                .delegate(backend)
                .build();

        TestingHttpServer testServer = delegatingCatalog.testServer();
        testServer.start();
        closeAfterClass(testServer::stop);

        return IcebergQueryRunner.builder()
                .setBaseDataDir(Optional.of(warehouseLocation))
                .setIcebergProperties(
                        ImmutableMap.<String, String>builder()
                                .put("iceberg.catalog.type", "rest")
                                .put("iceberg.rest-catalog.uri", testServer.getBaseUrl().toString())
                                .buildOrThrow())
                .addIcebergProperty("fs.hadoop.enabled", "true")
                .setAdditionalOverrideModule(binder -> newOptionalBinder(binder, EncryptionManagerFactory.class)
                        .setBinding()
                        .toInstance(new DefaultEncryptionManagerFactory(Optional.of(KMS_CLIENT))))
                .build();
    }

    @BeforeAll
    void setUp()
    {
        TrinoCatalogFactory catalogFactory = getConnectorService(getQueryRunner(), TrinoCatalogFactory.class);
        catalog = catalogFactory.create(SESSION.getIdentity());
    }

    @Test
    void testReadEncryptedParquetTable()
            throws Exception
    {
        String tableName = "enc_parquet_" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", tableName);

        createIcebergTable(schemaTableName, TABLE_SCHEMA);
        try {
            Table table = catalog.loadTable(SESSION, schemaTableName);
            setTableEncryptionKey(table, schemaTableName);
            EncryptionManager encryptionManager = createEncryptionManager(TEST_KEY_ID, KMS_CLIENT);

            DataFile dataFile = writeEncryptedDataFile(table, encryptionManager, createTestRecords(TABLE_SCHEMA, 100));
            table.newFastAppend().appendFile(dataFile).commit();

            assertThat(computeActual("SELECT bool_and(key_metadata IS NOT NULL) FROM \"" + tableName + "$files\"").getOnlyValue())
                    .isEqualTo(true);
            assertThat(computeActual("SELECT count(*), min(id), max(id), min(age), max(age) FROM " + tableName)
                    .getMaterializedRows().getFirst().getFields())
                    .containsExactly(100L, 0, 99, 0, 99);
        }
        finally {
            // Unregister without purge: the REST backend performs the purge server-side with
            // its own (plaintext) FileIO and cannot decrypt the table's metadata files.
            backend.dropTable(TableIdentifier.of("tpch", tableName), false);
        }
    }

    @Test
    void testRemoveOrphanFilesOnEncryptedTable()
            throws Exception
    {
        String tableName = "enc_orphan_files_" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", tableName);

        createIcebergTable(schemaTableName, TABLE_SCHEMA);
        try {
            Table table = catalog.loadTable(SESSION, schemaTableName);
            setTableEncryptionKey(table, schemaTableName);
            EncryptionManager encryptionManager = createEncryptionManager(TEST_KEY_ID, KMS_CLIENT);
            table.newFastAppend().appendFile(writeEncryptedDataFile(table, encryptionManager, createTestRecords(TABLE_SCHEMA, 100))).commit();
            assertThat(catalog.loadTable(SESSION, schemaTableName).currentSnapshot().keyId()).isNotNull();

            TrinoFileSystem fileSystem = getFileSystemFactory(getQueryRunner()).create(SESSION);
            Location orphanFile = Location.of(table.location()).appendPath("data/orphan.parquet");
            fileSystem.newOutputFile(orphanFile).createOrOverwrite(new byte[123]);

            Session session = Session.builder(getSession())
                    .setCatalogSessionProperty("iceberg", "remove_orphan_files_min_retention", "0s")
                    .build();
            assertQuerySucceeds(session, "ALTER TABLE " + tableName + " EXECUTE REMOVE_ORPHAN_FILES (retention_threshold => '0s')");

            assertThat(fileSystem.newInputFile(orphanFile).exists()).isFalse();
            assertThat(computeScalar("SELECT count(*) FROM " + tableName)).isEqualTo(100L);
        }
        finally {
            // Unregister without purge: see the note in testReadEncryptedParquetTable.
            backend.dropTable(TableIdentifier.of("tpch", tableName), false);
        }
    }

    private void createIcebergTable(SchemaTableName schemaTableName, Schema schema)
    {
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        schema,
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of(DEFAULT_FILE_FORMAT, "PARQUET"))
                .commitTransaction();
    }

    private void setTableEncryptionKey(Table table, SchemaTableName schemaTableName)
    {
        table.updateProperties()
                .set(ENCRYPTION_TABLE_KEY, TEST_KEY_ID)
                .commit();
    }
}
