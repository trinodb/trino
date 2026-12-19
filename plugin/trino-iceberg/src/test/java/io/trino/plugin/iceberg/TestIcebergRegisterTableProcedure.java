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
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.HiveMetastore;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.file.TestingIcebergFileMetastoreCatalogModule;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Verify.verify;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.plugin.hive.metastore.file.TestingFileHiveMetastore.createTestingFileHiveMetastore;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getTrinoCatalog;
import static io.trino.plugin.iceberg.IcebergUtil.METADATA_FOLDER_NAME;
import static io.trino.plugin.iceberg.IcebergUtil.getLatestMetadataLocation;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.CREATE_TABLE;
import static io.trino.testing.TestingAccessControlManager.privilege;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.apache.iceberg.Files.localInput;
import static org.apache.iceberg.TableProperties.WRITE_METADATA_LOCATION;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergRegisterTableProcedure
        extends AbstractTestQueryFramework
{
    private HiveMetastore metastore;
    private static final String TABLE_LOCATION_REQUIRED_CATALOG = "iceberg_table_location_required";

    private TrinoCatalog catalog;
    private File metastoreDir;
    private TrinoFileSystem fileSystem;
    private Path dataDir;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        metastoreDir = Files.createTempDirectory("test_iceberg_register_table").toFile();
        metastoreDir.deleteOnExit();
        metastore = createTestingFileHiveMetastore(HDFS_FILE_SYSTEM_FACTORY, Location.of(metastoreDir.getAbsolutePath()));

        // TODO: convert to IcebergQueryRunner when there is a replacement for HadoopTables that works with TrinoFileSystem
        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder()
                .setCatalog(ICEBERG_CATALOG)
                .setSchema("tpch")
                .build()).build();

        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch");

        dataDir = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");
        queryRunner.installPlugin(new TestingIcebergPlugin(dataDir, () -> Optional.of(new TestingIcebergFileMetastoreCatalogModule(metastore))));
        queryRunner.createCatalog(ICEBERG_CATALOG, "iceberg", ImmutableMap.of(
                "fs.hadoop.enabled", "true",
                "iceberg.register-table-procedure.enabled", "true",
                "iceberg.register-table-procedure.table-location-optional", "true"));
        queryRunner.createCatalog(TABLE_LOCATION_REQUIRED_CATALOG, "iceberg", ImmutableMap.of(
                "fs.hadoop.enabled", "true",
                "iceberg.register-table-procedure.enabled", "true"));
        queryRunner.execute("CREATE SCHEMA iceberg.tpch");
        return queryRunner;
    }

    @BeforeAll
    public void initFileSystem()
    {
        TrinoFileSystemFactory fileSystemFactory = getFileSystemFactory(getDistributedQueryRunner());
        fileSystem = fileSystemFactory.create(SESSION);
        catalog = getTrinoCatalog(metastore, fileSystemFactory, "iceberg");
    }

    @AfterAll
    public void tearDown()
            throws IOException
    {
        deleteRecursively(metastoreDir.toPath(), ALLOW_INSECURE);
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterTableWithTableLocation(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_table_with_table_location_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);

        String tableLocation = getTableLocation(tableName);
        // Drop table from hive metastore and use the same table name to register again with the metadata
        dropTableFromMetastore(tableName);

        assertUpdate("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')");

        assertThat(query(format("SELECT * FROM %s", tableName)))
                .matches("VALUES " +
                        "ROW(INT '1', VARCHAR 'INDIA', BOOLEAN 'true'), " +
                        "ROW(INT '2', VARCHAR 'USA', BOOLEAN 'false')");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testRegisterTableTrailingSlash()
    {
        testRegisterTableTrailingSlash("test_dir", "test_dir");
        testRegisterTableTrailingSlash("test_dir", "test_dir/");
        testRegisterTableTrailingSlash("test_dir/", "test_dir");
        testRegisterTableTrailingSlash("test_dir/", "test_dir/");
    }

    private void testRegisterTableTrailingSlash(String tableDir, String registeredTableDir)
    {
        String tableName = "test_register_table_trailing_slash_" + randomNameSuffix();

        String tableLocation = format("%s/%s/%s", dataDir, tableName, tableDir);
        String registeredTableLocation = format("%s/%s/%s", dataDir, tableName, registeredTableDir);

        assertUpdate(format("CREATE TABLE %s (a int) WITH (location = '%s')", tableName, tableLocation));
        assertUpdate(format("INSERT INTO %s VALUES 1", tableName), 1);

        // Drop table from metastore and use the same table name to register again with the metadata
        dropTableFromMetastore(tableName);

        assertUpdate(format("CALL iceberg.system.register_table (CURRENT_SCHEMA, '%s', '%s')", tableName, registeredTableLocation));

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES 1");
        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterPartitionedTable(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_partitioned_table_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (data int, part varchar) WITH (partitioning = ARRAY['part'], format = '" + icebergFileFormat + "')");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a')", 1);

        MaterializedResult partitions = computeActual(format("SELECT * FROM \"%s$partitions\"", tableName));
        assertThat(partitions.getMaterializedRows()).hasSize(1);

        String tableLocation = getTableLocation(tableName);
        dropTableFromMetastore(tableName);

        assertUpdate("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')");

        MaterializedResult partitionsAfterRegister = computeActual(format("SELECT * FROM \"%s$partitions\"", tableName));
        assertThat(partitions).isEqualTo(partitionsAfterRegister);

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterTableWithComments(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_table_with_comments_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);
        assertUpdate(format("COMMENT ON TABLE %s is 'my-table-comment'", tableName));
        assertUpdate(format("COMMENT ON COLUMN %s.a is 'a-comment'", tableName));
        assertUpdate(format("COMMENT ON COLUMN %s.b is 'b-comment'", tableName));
        assertUpdate(format("COMMENT ON COLUMN %s.c is 'c-comment'", tableName));

        String tableLocation = getTableLocation(tableName);
        // Drop table from hive metastore and use the same table name to register again with the metadata
        dropTableFromMetastore(tableName);

        assertUpdate("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')");

        assertThat(getTableComment(tableName)).isEqualTo("my-table-comment");
        assertThat(getColumnComment(tableName, "a")).isEqualTo("a-comment");
        assertThat(getColumnComment(tableName, "b")).isEqualTo("b-comment");
        assertThat(getColumnComment(tableName, "c")).isEqualTo("c-comment");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterTableWithShowCreateTable(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_table_with_show_create_table_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);

        String tableLocation = getTableLocation(tableName);
        String showCreateTableOld = (String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue();
        // Drop table from hive metastore and use the same table name to register again with the metadata
        dropTableFromMetastore(tableName);

        assertUpdate("CALL system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')");
        String showCreateTableNew = (String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue();

        assertThat(showCreateTableOld).isEqualTo(showCreateTableNew);
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterTableWithReInsert(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_table_with_re_insert_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);

        String tableLocation = getTableLocation(tableName);
        // Drop table from hive metastore and use the same table name to register again with the metadata
        dropTableFromMetastore(tableName);

        assertUpdate("CALL system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')");
        assertUpdate(format("INSERT INTO %s values(3, 'POLAND', true)", tableName), 1);

        assertThat(query(format("SELECT * FROM %s", tableName)))
                .matches("VALUES " +
                        "ROW(INT '1', VARCHAR 'INDIA', BOOLEAN 'true'), " +
                        "ROW(INT '2', VARCHAR 'USA', BOOLEAN 'false'), " +
                        "ROW(INT '3', VARCHAR 'POLAND', BOOLEAN 'true')");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterTableWithDroppedTable(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_table_with_dropped_table_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);

        String tableLocation = getTableLocation(tableName);
        String tableNameNew = tableName + "_new";
        // Drop table to verify register_table call fails when no metadata can be found (table doesn't exist)
        assertUpdate(format("DROP TABLE %s", tableName));

        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableNameNew + "', '" + tableLocation + "')",
                ".*No versioned metadata file exists at location.*");
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterTableWithDifferentTableName(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_table_with_different_table_name_old_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);

        String tableLocation = getTableLocation(tableName);
        String tableNameNew = tableName + "_new";
        // Drop table from hive metastore and use the same table name to register again with the metadata
        dropTableFromMetastore(tableName);

        assertUpdate("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableNameNew + "', '" + tableLocation + "')");
        assertUpdate(format("INSERT INTO %s values(3, 'POLAND', true)", tableNameNew), 1);

        assertThat(query(format("SELECT * FROM %s", tableNameNew)))
                .matches("VALUES " +
                        "ROW(INT '1', VARCHAR 'INDIA', BOOLEAN 'true'), " +
                        "ROW(INT '2', VARCHAR 'USA', BOOLEAN 'false'), " +
                        "ROW(INT '3', VARCHAR 'POLAND', BOOLEAN 'true')");
        assertUpdate(format("DROP TABLE %s", tableNameNew));
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    public void testRegisterTableWithMetadataFile(IcebergFileFormat icebergFileFormat)
    {
        String tableName = "test_register_table_with_metadata_file_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);

        String tableLocation = getTableLocation(tableName);
        String metadataLocation = getLatestMetadataLocation(fileSystem, tableLocation);
        String metadataFileName = metadataLocation.substring(metadataLocation.lastIndexOf("/") + 1);
        // Drop table from hive metastore and use the same table name to register again with the metadata
        dropTableFromMetastore(tableName);

        assertUpdate("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "', '" + metadataFileName + "')");
        assertUpdate(format("INSERT INTO %s values(3, 'POLAND', true)", tableName), 1);

        assertThat(query(format("SELECT * FROM %s", tableName)))
                .matches("VALUES " +
                        "ROW(INT '1', VARCHAR 'INDIA', BOOLEAN 'true'), " +
                        "ROW(INT '2', VARCHAR 'USA', BOOLEAN 'false'), " +
                        "ROW(INT '3', VARCHAR 'POLAND', BOOLEAN 'true')");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testRegisterTableWithoutTableLocation()
    {
        String tableName = "test_register_table_without_table_location_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 a", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES 2", 1);
        String tableLocation = getTableLocation(tableName);
        String metadataLocation = tableLocation + "/" + METADATA_FOLDER_NAME;
        String latestMetadataFile = getLatestMetadataLocation(fileSystem, metadataLocation);
        String latestMetadataFileName = latestMetadataFile.substring(latestMetadataFile.lastIndexOf('/') + 1);

        // The latest metadata file in metadata_location is used, and the table location is taken from it
        dropTableFromMetastore(tableName);
        assertUpdate("CALL iceberg.system.register_table(schema_name => CURRENT_SCHEMA, table_name => '%s', metadata_location => '%s')".formatted(tableName, metadataLocation));
        assertThat(getTableLocation(tableName)).isEqualTo(tableLocation);
        assertQuery("SELECT * FROM " + tableName, "VALUES 1, 2");

        // A specific metadata file
        dropTableFromMetastore(tableName);
        assertUpdate("CALL iceberg.system.register_table(schema_name => CURRENT_SCHEMA, table_name => '%s', metadata_location => '%s', metadata_file_name => '%s')".formatted(tableName, metadataLocation, latestMetadataFileName));
        assertThat(getTableLocation(tableName)).isEqualTo(tableLocation);
        assertQuery("SELECT * FROM " + tableName, "VALUES 1, 2");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testRegisterTableWithoutTableLocationNotAllowed()
    {
        String tableName = "test_register_table_without_table_location_not_allowed_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 a", 1);
        String tableLocation = getTableLocation(tableName);
        String metadataLocation = tableLocation + "/" + METADATA_FOLDER_NAME;
        dropTableFromMetastore(tableName);

        // Without iceberg.register-table-procedure.table-location-optional, table_location is still required
        assertQueryFails(
                "CALL %s.system.register_table(schema_name => 'tpch', table_name => '%s', metadata_location => '%s')".formatted(TABLE_LOCATION_REQUIRED_CATALOG, tableName, metadataLocation),
                ".*table_location cannot be null or empty.*");
        assertQueryFails(
                "CALL %s.system.register_table('tpch', '%s')".formatted(TABLE_LOCATION_REQUIRED_CATALOG, tableName),
                ".*table_location cannot be null or empty.*");
        assertThat(computeActual("SHOW TABLES LIKE '" + tableName + "'").getRowCount()).isZero();

        assertUpdate("CALL %s.system.register_table(schema_name => 'tpch', table_name => '%s', table_location => '%s', metadata_location => '%s')".formatted(TABLE_LOCATION_REQUIRED_CATALOG, tableName, tableLocation, metadataLocation));
        assertQuery("SELECT * FROM " + tableName, "VALUES 1");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testRegisterTableWithoutTableLocationOutsideMetadata()
            throws IOException
    {
        // Metadata stored outside the table location, so the table location can only come from the metadata file
        String tableName = "test_register_table_without_table_location_outside_metadata_" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", tableName);
        String tableLocation = catalog.defaultTableLocation(IcebergTestUtils.SESSION, schemaTableName);
        String writeMetadataLocation = tableLocation + "_metadata";
        // No metadata is written under the table location, so create it up front, as an external table location must exist
        fileSystem.createDirectory(Location.of(tableLocation));
        catalog.newCreateTableTransaction(
                        IcebergTestUtils.SESSION,
                        schemaTableName,
                        new Schema(Types.NestedField.optional(1, "x", Types.LongType.get())),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.of(tableLocation),
                        ImmutableMap.of(WRITE_METADATA_LOCATION, writeMetadataLocation))
                .commitTransaction();
        String registeredTableName = "registered_" + tableName;

        assertUpdate("CALL iceberg.system.register_table(schema_name => CURRENT_SCHEMA, table_name => '%s', metadata_location => '%s')".formatted(registeredTableName, writeMetadataLocation));
        assertUpdate("INSERT INTO " + registeredTableName + " VALUES 7", 1);
        assertQuery("SELECT * FROM " + registeredTableName, "VALUES 7");

        // Both tables share the table location, so unregister the original before dropping the registered one
        dropTableFromMetastore(tableName);
        assertUpdate("DROP TABLE " + registeredTableName);
    }

    @Test
    public void testRegisterTableWithoutTableLocationInvalidDeclaredLocation()
            throws IOException
    {
        String tableName = "test_register_table_invalid_declared_location_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 a", 1);
        String tableLocation = getTableLocation(tableName);
        String latestMetadataFile = getLatestMetadataLocation(fileSystem, tableLocation + "/" + METADATA_FOLDER_NAME);

        // Copy the metadata file to another directory, with a location that is not a valid file system location
        Path copiedMetadataDirectory = Files.createTempDirectory("test_register_table_invalid_declared_location");
        String metadataJson = Files.readString(Path.of(latestMetadataFile));
        String invalidMetadataJson = metadataJson.replaceFirst("\"location\"\\s*:\\s*\"[^\"]*\"", "\"location\":\"not-a-location\"");
        assertThat(invalidMetadataJson).isNotEqualTo(metadataJson);
        Path copiedMetadataFile = copiedMetadataDirectory.resolve(Path.of(latestMetadataFile).getFileName());
        Files.writeString(copiedMetadataFile, invalidMetadataJson);

        assertQueryFails(
                "CALL iceberg.system.register_table(schema_name => CURRENT_SCHEMA, table_name => '%s', metadata_location => '%s')".formatted(tableName + "_new", copiedMetadataDirectory),
                ".*does not declare a valid table location: \\[not-a-location].*");
        assertThat(computeActual("SHOW TABLES LIKE '" + tableName + "_new'").getRowCount()).isZero();

        deleteRecursively(copiedMetadataDirectory, ALLOW_INSECURE);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testRegisterTableWithNoMetadataFile()
            throws IOException
    {
        IcebergFileFormat icebergFileFormat = IcebergFileFormat.ORC;
        String tableName = "test_register_table_with_no_metadata_file_" + icebergFileFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean) with (format = '%s')", tableName, icebergFileFormat));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);

        String tableLocation = getTableLocation(tableName);
        String tableNameNew = tableName + "_new";
        // Delete files under metadata directory to verify register_table call fails
        deleteRecursively(Path.of(tableLocation, METADATA_FOLDER_NAME), ALLOW_INSECURE);

        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableNameNew + "', '" + tableLocation + "')",
                ".*No versioned metadata file exists at location.*");
        dropTableFromMetastore(tableName);
        deleteRecursively(Path.of(tableLocation), ALLOW_INSECURE);
    }

    @Test
    public void testRegisterTableWithInvalidMetadataFile()
            throws IOException
    {
        String tableName = "test_register_table_with_invalid_metadata_file_" + randomNameSuffix();

        assertUpdate(format("CREATE TABLE %s (a int, b varchar, c boolean)", tableName));
        assertUpdate(format("INSERT INTO %s values(1, 'INDIA', true)", tableName), 1);
        assertUpdate(format("INSERT INTO %s values(2, 'USA', false)", tableName), 1);

        Location tableLocation = Location.of(getTableLocation(tableName));
        String tableNameNew = tableName + "_new";
        Location metadataDirectoryLocation = tableLocation.appendPath(METADATA_FOLDER_NAME);
        FileIterator fileIterator = fileSystem.listFiles(metadataDirectoryLocation);
        // Find one invalid metadata file inside metadata folder
        String invalidMetadataFileName = "invalid-default.avro";
        while (fileIterator.hasNext()) {
            FileEntry fileEntry = fileIterator.next();
            if (fileEntry.location().fileName().endsWith(".avro")) {
                invalidMetadataFileName = fileEntry.location().fileName();
                break;
            }
        }

        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableNameNew + "', '" + tableLocation + "', '" + invalidMetadataFileName + "')",
                "Invalid metadata file: .*");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testRegisterTableWithNonExistingTableLocation()
    {
        String tableName = "test_register_table_with_non_existing_table_location_" + randomNameSuffix();
        String tableLocation = "/test/iceberg/hive/warehouse/orders_5-581fad8517934af6be1857a903559d44";
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')",
                ".*No versioned metadata file exists at location.*");
    }

    @Test
    public void testRegisterTableWithNonExistingMetadataFile()
    {
        String tableName = "test_register_table_with_non_existing_metadata_file_" + randomNameSuffix();
        String nonExistingMetadataFileName = "00003-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json";
        String tableLocation = "/test/iceberg/hive/warehouse/orders_5-581fad8517934af6be1857a903559d44";
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "', '" + nonExistingMetadataFileName + "')",
                "Metadata file does not exist: .*");
    }

    @Test
    public void testRegisterTableWithNonExistingSchema()
    {
        String tableLocation = "/test/iceberg/hive/orders_5-581fad8517934af6be1857a903559d44";
        assertQueryFails("CALL iceberg.system.register_table ('invalid_schema', 'test_table', '" + tableLocation + "')",
                ".*Schema '(.*)' does not exist.*");
    }

    @Test
    public void testRegisterTableWithExistingTable()
    {
        String tableName = "test_register_table_with_existing_table_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (a int, b varchar, c boolean)");
        assertUpdate("INSERT INTO " + tableName + " values(1, 'INDIA', true)", 1);
        String tableLocation = getTableLocation(tableName);

        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')",
                ".*Table already exists.*");
        assertUpdate(format("DROP TABLE %s", tableName));
    }

    @Test
    public void testRegisterTableWithInvalidURIScheme()
    {
        String tableName = "test_register_table_with_invalid_uri_scheme_" + randomNameSuffix();
        String nonExistedMetadataFileName = "00003-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json";
        String tableLocation = "invalid://hadoop-master:9000/test/iceberg/hive/orders_5-581fad8517934af6be1857a903559d44";
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "', '" + nonExistedMetadataFileName + "')",
                ".*Invalid metadata file location: .*");
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')",
                ".*Failed checking metadata location: .*");
    }

    @Test
    public void testRegisterTableWithInvalidParameter()
    {
        String tableName = "test_register_table_with_invalid_parameter_" + randomNameSuffix();
        String tableLocation = "/test/iceberg/hive/table1/";

        assertQueryFails(format("CALL iceberg.system.register_table (CURRENT_SCHEMA, '%s')", tableName),
                ".*metadata_location must be provided when table_location is not.*");
        assertQueryFails(
                "CALL iceberg.system.register_table (CURRENT_SCHEMA)",
                ".*'TABLE_NAME' is missing.*");
        assertQueryFails(
                "CALL iceberg.system.register_table ()",
                ".*'SCHEMA_NAME' is missing.*");

        assertQueryFails(
                "CALL iceberg.system.register_table (null, null, null)",
                ".*schema_name cannot be null or empty.*");
        assertQueryFails(
                "CALL iceberg.system.register_table (CURRENT_SCHEMA, null, null)",
                ".*table_name cannot be null or empty.*");
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', null)",
                ".*metadata_location must be provided when table_location is not.*");

        assertQueryFails("CALL iceberg.system.register_table ('', '" + tableName + "', '" + tableLocation + "')",
                ".*schema_name cannot be null or empty.*");
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '', '" + tableLocation + "')",
                ".*table_name cannot be null or empty.*");
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '')",
                ".*table_location cannot be empty when provided as an argument.*");
        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "', '')",
                ".*metadata_file_name cannot be empty when provided as an argument.*");

        assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', 'not-a-location')",
                ".*Invalid table_location: \\[not-a-location].*");
        assertQueryFails("CALL iceberg.system.register_table(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "', metadata_location => '')",
                ".*metadata_location cannot be empty when provided as an argument.*");
        assertQueryFails("CALL iceberg.system.register_table(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "', metadata_location => 'not-a-location')",
                ".*Invalid metadata_location: \\[not-a-location].*");
    }

    @Test
    public void testRegisterTableWithInvalidMetadataFileName()
    {
        String tableName = "test_register_table_with_invalid_metadata_file_name_" + randomNameSuffix();
        String tableLocation = "/test/iceberg/hive";

        String[] invalidMetadataFileNames = {
                "/",
                "../",
                "../../",
                "../../somefile.metadata.json",
        };

        for (String invalidMetadataFileName : invalidMetadataFileNames) {
            assertQueryFails("CALL iceberg.system.register_table (CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "', '" + invalidMetadataFileName + "')",
                    ".*is not a valid metadata file.*");
        }
    }

    @Test
    public void testRegisterHadoopTableAndRead()
    {
        // create a temporary table to generate data file
        String tempTableName = "temp_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tempTableName + " (id INT, name VARCHAR) WITH (format = 'ORC')");
        assertUpdate("INSERT INTO " + tempTableName + " values(1, 'INDIA')", 1);
        String dataFilePath = (String) computeScalar("SELECT \"$path\" FROM " + tempTableName);

        // create hadoop table
        String hadoopTableName = "hadoop_table_" + randomNameSuffix();
        String hadoopTableLocation = metastoreDir.getPath() + "/" + hadoopTableName;
        HadoopTables hadoopTables = new HadoopTables();
        Schema schema = new Schema(ImmutableList.of(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get())));
        Table table = hadoopTables.create(
                schema,
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                ImmutableMap.of("write.format.default", "ORC"),
                hadoopTableLocation);

        // append data file to hadoop table
        DataFile dataFile =
                DataFiles.builder(PartitionSpec.unpartitioned())
                        .withFormat(FileFormat.ORC)
                        .withInputFile(localInput(new File(dataFilePath)))
                        .withPath(dataFilePath)
                        .withRecordCount(1)
                        .build();
        table.newFastAppend()
                .appendFile(dataFile)
                .commit();

        // Hadoop style version number
        assertThat(Location.of(getLatestMetadataLocation(fileSystem, hadoopTableLocation)).fileName())
                .isEqualTo("v2.metadata.json");

        // Try registering hadoop table in Trino and read it
        String registeredTableName = "registered_table_" + randomNameSuffix();
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(registeredTableName, hadoopTableLocation));
        assertQuery("SELECT * FROM " + registeredTableName, "VALUES (1, 'INDIA')");

        // Verify the table can be written to despite using non-standard metadata file name
        assertUpdate("INSERT INTO " + registeredTableName + " VALUES (2, 'POLAND')", 1);
        assertQuery("SELECT * FROM " + registeredTableName, "VALUES (1, 'INDIA'), (2, 'POLAND')");

        // New metadata file is written using standard file name convention
        assertThat(Location.of(getLatestMetadataLocation(fileSystem, hadoopTableLocation)).fileName())
                .matches("00003-.*\\.metadata\\.json");

        assertUpdate("DROP TABLE " + registeredTableName);
        assertUpdate("DROP TABLE " + tempTableName);
    }

    @Test
    void testRegisterTableAccessControl()
    {
        String tableName = "test_register_table_access_control_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 a", 1);
        String tableLocation = getTableLocation(tableName);
        assertUpdate("CALL system.unregister_table(CURRENT_SCHEMA, '" + tableName + "')");

        assertAccessDenied(
                "CALL system.register_table(CURRENT_SCHEMA, '" + tableName + "', '" + tableLocation + "')",
                "Cannot create table .*",
                privilege(tableName, CREATE_TABLE));
    }

    @Test
    void testWriteMetadataLocation()
    {
        String table = "test_write_metadata_location" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);
        String tableLocation = catalog.defaultTableLocation(IcebergTestUtils.SESSION, schemaTableName);
        String writeMetadataLocation = tableLocation + "/write_metadata_location"; // Avoid the default /metadata directory

        catalog.newCreateTableTransaction(
                        IcebergTestUtils.SESSION,
                        schemaTableName,
                        new Schema(Types.NestedField.optional(1, "x", Types.LongType.get())),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(IcebergTestUtils.SESSION, schemaTableName)),
                        ImmutableMap.of(WRITE_METADATA_LOCATION, writeMetadataLocation))
                .commitTransaction();

        String registeredTableName = "registered_table_" + randomNameSuffix();

        assertUpdate("CALL system.register_table(schema_name=>CURRENT_SCHEMA, table_name=>'%s', table_location=>'%s', metadata_location=>'%s')".formatted(registeredTableName, tableLocation, writeMetadataLocation));
        assertQueryReturnsEmptyResult("TABLE " + registeredTableName);

        assertUpdate("DROP TABLE " + registeredTableName);
    }

    private String getTableLocation(String tableName)
    {
        Pattern locationPattern = Pattern.compile(".*location = '(.*?)'.*", Pattern.DOTALL);
        Matcher matcher = locationPattern.matcher((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue());
        if (matcher.find()) {
            String location = matcher.group(1);
            verify(!matcher.find(), "Unexpected second match");
            return location;
        }
        throw new IllegalStateException("Location not found in SHOW CREATE TABLE result");
    }

    private void dropTableFromMetastore(String tableName)
    {
        metastore.dropTable(getSession().getSchema().orElseThrow(), tableName, false);
        assertThat(metastore.getTable(getSession().getSchema().orElseThrow(), tableName)).as("Table in metastore should be dropped").isEmpty();
    }

    private String getColumnComment(String tableName, String columnName)
    {
        return (String) computeScalar("SELECT comment FROM information_schema.columns WHERE table_schema = '" + getSession().getSchema().orElseThrow() + "' AND table_name = '" + tableName + "' AND column_name = '" + columnName + "'");
    }
}
