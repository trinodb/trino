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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;
import io.airlift.concurrent.MoreFutures;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveType;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Storage;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.plugin.hive.HivePlugin;
import io.trino.plugin.hive.HiveStorageFormat;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.ArrayType;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import io.trino.testing.services.junit.SequentialMethods;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortField;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.InternalWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.iceberg.IcebergColumnHandle.pathColumnHandle;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.getMetadataFileAndUpdatedMillis;
import static io.trino.plugin.iceberg.IcebergTestUtils.getParquetFileMetadata;
import static io.trino.plugin.iceberg.IcebergTestUtils.getTrinoCatalog;
import static io.trino.plugin.iceberg.util.EqualityDeleteUtils.writeEqualityDeleteForTable;
import static io.trino.plugin.iceberg.util.EqualityDeleteUtils.writeEqualityDeleteForTableWithSchema;
import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.QueryAssertions.copyTpchTables;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tpch.TpchTable.NATION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.String.format;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.apache.iceberg.FileContent.EQUALITY_DELETES;
import static org.apache.iceberg.FileContent.POSITION_DELETES;
import static org.apache.iceberg.FileFormat.AVRO;
import static org.apache.iceberg.FileFormat.ORC;
import static org.apache.iceberg.FileFormat.PARQUET;
import static org.apache.iceberg.Files.localOutput;
import static org.apache.iceberg.TableProperties.DEFAULT_NAME_MAPPING;
import static org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED;
import static org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX;
import static org.apache.iceberg.TableProperties.PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX;
import static org.apache.iceberg.TableProperties.SPLIT_SIZE;
import static org.apache.iceberg.TableUtil.formatVersion;
import static org.apache.iceberg.encryption.EncryptedFiles.encryptedOutput;
import static org.apache.iceberg.expressions.Expressions.bucket;
import static org.apache.iceberg.expressions.Expressions.ref;
import static org.apache.iceberg.formats.FormatModelRegistry.positionDeleteWriteBuilder;
import static org.apache.iceberg.mapping.NameMappingParser.toJson;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods // Uses file metastore sharing location between catalogs
public class TestIcebergV2
        extends AbstractTestQueryFramework
{
    private HiveMetastore metastore;
    private TrinoFileSystemFactory fileSystemFactory;
    private TrinoCatalog catalog;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session icebergSession = testSessionBuilder()
                .setCatalog(ICEBERG_CATALOG)
                .setSchema("tpch")
                .build();

        QueryRunner queryRunner = DistributedQueryRunner.builder(icebergSession).build();

        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch");

        Path dataDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");
        verify(dataDirectory.toFile().mkdirs());

        queryRunner.installPlugin(new TestingIcebergPlugin(dataDirectory));
        queryRunner.createCatalog(ICEBERG_CATALOG, "iceberg", Map.of(
                "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                "hive.metastore.catalog.dir", dataDirectory.toString(),
                "fs.hadoop.enabled", "true"));

        metastore = getHiveMetastore(queryRunner);
        fileSystemFactory = getFileSystemFactory(queryRunner);
        catalog = getTrinoCatalog(metastore, fileSystemFactory, "iceberg");

        queryRunner.installPlugin(new HivePlugin());
        queryRunner.createCatalog("hive", "hive", Map.of(
                "hive.security", "allow-all",
                "hive.metastore", "file",
                // Intentionally sharing the file metastore directory with Iceberg
                "hive.metastore.catalog.dir", dataDirectory.toString(),
                "fs.hadoop.enabled", "true"));

        queryRunner.execute("CREATE SCHEMA tpch");
        copyTpchTables(queryRunner, "tpch", "tiny", List.of(NATION));

        return queryRunner;
    }

    @Test
    public void testSettingFormatVersion()
    {
        try (TestTable table = newTrinoTable("test_setting_format_version_", "WITH (format_version = 2) AS SELECT * FROM tpch.tiny.nation")) {
            assertThat(formatVersion(loadTable(table.getName()))).isEqualTo(2);
        }

        try (TestTable table = newTrinoTable("test_setting_format_version_", "WITH (format_version = 1) AS SELECT * FROM tpch.tiny.nation")) {
            assertThat(formatVersion(loadTable(table.getName()))).isEqualTo(1);
        }
    }

    @Test
    public void testDefaultFormatVersion()
    {
        try (TestTable table = newTrinoTable("test_default_format_version_", "AS SELECT * FROM tpch.tiny.nation")) {
            assertThat(formatVersion(loadTable(table.getName()))).isEqualTo(2);
        }
    }

    @Test
    public void testSetPropertiesObjectStoreLayoutEnabled()
    {
        try (TestTable table = newTrinoTable("test_object_store", "(x int) WITH (object_store_layout_enabled = false)")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("object_store_layout_enabled");
            assertThat(loadTable(table.getName()).properties())
                    .doesNotContainKey("write.object-storage.enabled");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES object_store_layout_enabled = true");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("object_store_layout_enabled = true");
            assertThat(loadTable(table.getName()).properties())
                    .containsEntry("write.object-storage.enabled", "true");
        }
    }

    @Test
    public void testSetPropertiesDataLocation()
    {
        try (TestTable table = newTrinoTable("test_data_location", "(x int)")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("data_location =");
            assertThat(loadTable(table.getName()).properties())
                    .doesNotContainKey("write.data.path");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES data_location = 'local:///data-location'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("data_location = 'local:///data-location'");
            assertThat(loadTable(table.getName()).properties())
                    .containsEntry("write.data.path", "local:///data-location");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES object_store_layout_enabled = true, data_location = 'local:///data-location'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("object_store_layout_enabled = true")
                    .contains("data_location = 'local:///data-location'");
            assertThat(loadTable(table.getName()).properties())
                    .containsEntry("write.object-storage.enabled", "true")
                    .containsEntry("write.data.path", "local:///data-location");
        }
    }

    @Test
    public void testV2TableRead()
    {
        try (TestTable table = newTrinoTable("test_v2_table_read_", "WITH (format_version = 1) AS SELECT * FROM tpch.tiny.nation")) {
            updateTableToV2(table.getName());
            assertQuery("SELECT * FROM " + table.getName(), "SELECT * FROM nation");
        }
    }

    @Test
    public void testPositionDeletesAfterPartitionSpecEvolution()
    {
        try (TestTable table = newTrinoTable("test_position_deletes_after_partition_evolution_", "WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.tiny.nation")) {
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['bucket(name, 4)']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (25, 'ATLANTIS', 0, 'mythical')", 1);
            // Deletes rows from data files written under both the previous and the current partition spec
            assertUpdate("DELETE FROM " + table.getName() + " WHERE name LIKE 'A%'", 3);
            assertQuery("SELECT count(*) FROM " + table.getName(), "VALUES 23");
            assertQuery("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = " + POSITION_DELETES.id(), "VALUES 3");
        }
    }

    @Test
    public void testV2TableWithPositionDelete()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_v2_row_delete_", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);

            String dataFilePath = (String) computeActual("SELECT file_path FROM \"" + tableName + "$files\" LIMIT 1").getOnlyValue();

            writePositionDeletes(icebergTable, PARQUET, dataFilePath, 0L);
            assertQuery("SELECT count(*) FROM " + tableName, "VALUES 24");
        }
    }

    @Test
    public void testV2CrossFormatPositionDeleteFiles()
            throws Exception
    {
        Session singleWriterSession = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                .build();
        for (FileFormat deleteFormat : List.of(ORC, AVRO)) {
            String tableName = "test_v2_cross_format_delete_" + deleteFormat.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();
            assertUpdate("CREATE TABLE " + tableName + " (id integer, name varchar) WITH (format = 'PARQUET')");
            try {
                assertUpdate(singleWriterSession, "INSERT INTO " + tableName + " VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')", 4);
                Table icebergTable = loadTable(tableName);

                String dataFilePath = (String) computeScalar("SELECT file_path FROM \"" + tableName + "$files\"");

                writePositionDeletes(icebergTable, deleteFormat, dataFilePath, 0L, 2L);
                assertThat(query("SELECT id, name FROM " + tableName))
                        .matches("VALUES (2, VARCHAR 'b'), (4, VARCHAR 'd')");
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS " + tableName);
            }
        }
    }

    @Test
    public void testV2TableWithEqualityDelete()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_v2_equality_delete", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            ZonedDateTime fileModifiedTimeBeforeDelete = (ZonedDateTime) computeScalar("SELECT MAX(\"$file_modified_time\") FROM " + tableName);
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey != 1");
            assertThat(computeScalar("SELECT MAX(\"$file_modified_time\") FROM " + tableName)).isEqualTo(fileModifiedTimeBeforeDelete);
            // nationkey is before the equality delete column in the table schema, comment is after
            assertQuery("SELECT nationkey, comment FROM " + tableName, "SELECT nationkey, comment FROM nation WHERE regionkey != 1");

            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation", 25);
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {2L})), ImmutableMap.of("regionkey", 2L));
            // the equality delete file is applied to 2 data files
            assertQuery("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 2");
        }
    }

    @Test
    public void testV2TableWithEqualityDeleteDifferentColumnOrder()
            throws Exception
    {
        // Specify equality delete filter with different column order from table definition
        try (TestTable table = newTrinoTable("test_v2_equality_delete_different_order", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.empty(), ImmutableMap.of("regionkey", 1L, "name", "ARGENTINA"));
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE name != 'ARGENTINA'");
            // nationkey is before the equality delete column in the table schema, comment is after
            assertQuery("SELECT nationkey, comment FROM " + tableName, "SELECT nationkey, comment FROM nation WHERE name != 'ARGENTINA'");
        }
    }

    @Test
    public void testV2TableWithEqualityDeleteWhenColumnIsNested()
            throws Exception
    {
        String tableDefinition = "AS SELECT regionkey, ARRAY[1,2] array_column, MAP(ARRAY[1], ARRAY[2]) map_column, " +
                "CAST(ROW(1, 2e0) AS ROW(x BIGINT, y DOUBLE)) row_column FROM tpch.tiny.nation";
        try (TestTable table = newTrinoTable("test_v2_equality_delete_column_nested", tableDefinition)) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));
            assertQuery("SELECT array_column[1], map_column[1], row_column.x FROM " + tableName, "SELECT 1, 2, 1 FROM nation WHERE regionkey != 1");
        }
    }

    @Test
    public void testParquetMissingFieldId()
            throws Exception
    {
        String hiveTableName = "test_hive_parquet" + randomNameSuffix();
        assertUpdate("CREATE TABLE hive.tpch." + hiveTableName + "(names ARRAY(varchar)) WITH (format = 'PARQUET')");
        assertUpdate("INSERT INTO hive.tpch." + hiveTableName + " VALUES ARRAY['Alice', 'Bob'], ARRAY['Carol', 'Dave'], ARRAY['Eve', 'Frank']", 3);

        String location = metastore.getTable("tpch", hiveTableName).orElseThrow().getStorage().getLocation();
        FileIterator files = fileSystemFactory.create(SESSION).listFiles(Location.of(location));
        ImmutableList.Builder<FileEntry> fileEntries = ImmutableList.builder();
        while (files.hasNext()) {
            FileEntry file = files.next();
            if (!file.location().path().contains(".trinoSchema") && !file.location().path().contains(".trinoPermissions")) {
                fileEntries.add(file);
            }
        }
        FileEntry parquetFile = getOnlyElement(fileEntries.build());

        String icebergTableName = "test_iceberg_parquet" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + icebergTableName + "(names ARRAY(varchar))");
        Table icebergTable = loadTable(icebergTableName);
        icebergTable.newAppend()
                .appendFile(DataFiles.builder(icebergTable.spec())
                        .withPath(parquetFile.location().toString())
                        .withFileSizeInBytes(parquetFile.length())
                        .withRecordCount(3)
                        .withFormat(PARQUET).build())
                .commit();
        icebergTable.updateProperties()
                .set("schema.name-mapping.default", "[{\"field-id\":1,\"names\":[\"names\"]}]")
                .commit();

        assertQuery("SELECT * FROM " + icebergTableName, "VALUES ARRAY['Alice', 'Bob'], ARRAY['Carol', 'Dave'], ARRAY['Eve', 'Frank']");

        assertUpdate("DROP TABLE hive.tpch." + hiveTableName);
        assertUpdate("DROP TABLE " + icebergTableName);
    }

    @Test
    public void testMigratedDataWithAlteredSchemaAndRemovedNameMapping()
            throws Exception
    {
        for (FileFormat fileFormat : List.of(PARQUET, ORC, AVRO)) {
            String formatName = fileFormat.name();
            String hiveTableName = "test_hive_migrated_schema_" + formatName.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
            String icebergTableName = "test_iceberg_migrated_schema_" + formatName.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
            try {
                assertUpdate(
                        "CREATE TABLE hive.tpch." + hiveTableName +
                                " (doc_id varchar, nested_struct ROW(id integer, name varchar, address ROW(a integer, b varchar)), nested_map MAP(varchar, integer), nested_array ARRAY(ROW(x integer, y varchar))) WITH (format = '" + formatName + "')");
                assertUpdate(
                        "INSERT INTO hive.tpch." + hiveTableName +
                                " VALUES ('Doc213', ROW(1, 'P. Sherman', ROW(42, 'Wallaby Way')), map(ARRAY['k1'], ARRAY[100]), ARRAY[ROW(7, 'seven')])",
                        1);

                TableDataFile dataFile = getOnlyTableDataFile(hiveTableName);

                assertUpdate(
                        "CREATE TABLE " + icebergTableName +
                                " (doc_id varchar, nested_struct ROW(id integer, name varchar, address ROW(a integer, b varchar)), nested_map MAP(varchar, integer), nested_array ARRAY(ROW(x integer, y varchar))) WITH (format = '" + formatName + "')");
                Table icebergTable = loadTable(icebergTableName);
                icebergTable.newAppend()
                        .appendFile(DataFiles.builder(icebergTable.spec())
                                .withPath(dataFile.path())
                                .withFileSizeInBytes(dataFile.fileSize())
                                .withRecordCount(1)
                                .withFormat(fileFormat)
                                .build())
                        .commit();
                icebergTable.updateProperties()
                        .set(DEFAULT_NAME_MAPPING, toJson(MappingUtil.create(icebergTable.schema())))
                        .commit();

                assertUpdate("ALTER TABLE " + icebergTableName + " RENAME COLUMN nested_struct TO nested_struct_moved");
                assertQuery(
                        "SELECT doc_id, nested_struct_moved.name, nested_struct_moved.address.a, nested_struct_moved.address.b, nested_map['k1'], nested_array[1].x, nested_array[1].y FROM " + icebergTableName,
                        "VALUES ('Doc213', 'P. Sherman', 42, 'Wallaby Way', 100, 7, 'seven')");

                // Removing the name mapping causes migrated files lacking Iceberg field IDs (including unchanged doc_id) to read back as NULL
                loadTable(icebergTableName).updateProperties().remove(DEFAULT_NAME_MAPPING).commit();
                assertThat(query(
                        "SELECT doc_id, nested_struct_moved.name, nested_struct_moved.address.a, nested_struct_moved.address.b, nested_map, nested_array FROM " + icebergTableName))
                        .matches("VALUES (CAST(NULL AS varchar), CAST(NULL AS varchar), CAST(NULL AS integer), CAST(NULL AS varchar), CAST(NULL AS map(varchar, integer)), CAST(NULL AS array(row(x integer, y varchar))))");
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS hive.tpch." + hiveTableName);
                assertUpdate("DROP TABLE IF EXISTS " + icebergTableName);
            }
        }
    }

    @Test
    public void testMigratedDataWithPartialNameMapping()
            throws Exception
    {
        for (FileFormat fileFormat : List.of(PARQUET, ORC, AVRO)) {
            String formatName = fileFormat.name();
            String hiveTableName = "test_hive_partial_mapping_" + formatName.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
            String icebergTableName = "test_iceberg_partial_mapping_" + formatName.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
            try {
                assertUpdate("CREATE TABLE hive.tpch." + hiveTableName + " (a integer, b integer, nested ROW(x integer, y integer), m MAP(varchar, ROW(z integer))) WITH (format = '" + formatName + "')");
                assertUpdate("INSERT INTO hive.tpch." + hiveTableName + " VALUES (1, 2, ROW(10, 20), MAP(ARRAY['k1', 'k2'], ARRAY[ROW(30), ROW(40)]))", 1);

                TableDataFile dataFile = getOnlyTableDataFile(hiveTableName);

                assertUpdate("CREATE TABLE " + icebergTableName + " (a integer, b integer, nested ROW(x integer, y integer), m MAP(varchar, ROW(z integer))) WITH (format = '" + formatName + "')");
                Table icebergTable = loadTable(icebergTableName);
                icebergTable.newAppend()
                        .appendFile(DataFiles.builder(icebergTable.spec())
                                .withPath(dataFile.path())
                                .withFileSizeInBytes(dataFile.fileSize())
                                .withRecordCount(1)
                                .withFormat(fileFormat)
                                .build())
                        .commit();
                icebergTable.updateProperties()
                        .set(DEFAULT_NAME_MAPPING,
                                """
                                [
                                  {"field-id": 1, "names": ["a"]},
                                  {"field-id": 2, "names": ["c"]},
                                  {"field-id": 3, "names": ["nested"], "fields": [
                                    {"field-id": 5, "names": ["x"]}]},
                                  {"field-id": 4, "names": ["m"], "fields": [
                                    {"field-id": 7, "names": ["key"]}]}
                                ]""")
                        .commit();

                // The file fields b, nested.y, and m.value have no ID because the mapping does not list them, so they read as missing.
                // Parquet reads a struct with no fields in the file as NULL, like testMapValueSchemaChange.
                // TODO https://github.com/trinodb/trino/issues/15822 Read a non-null struct with no fields in the file as ROW(NULL) instead of NULL, as ORC and Avro do
                String expectedMap = fileFormat == PARQUET ? "MAP(ARRAY['k1', 'k2'], ARRAY[NULL, NULL])" : "MAP(ARRAY['k1', 'k2'], ARRAY[ROW(NULL), ROW(NULL)])";
                assertThat(query("SELECT a, b, nested, m FROM " + icebergTableName))
                        .matches("SELECT 1, CAST(NULL AS integer), CAST(ROW(10, NULL) AS ROW(x integer, y integer)), CAST(" + expectedMap + " AS MAP(varchar, ROW(z integer)))");
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS hive.tpch." + hiveTableName);
                assertUpdate("DROP TABLE IF EXISTS " + icebergTableName);
            }
        }
    }

    @Test
    public void testMigratedOrcMapKeyWithPartialNameMapping()
    {
        String hiveTableName = "test_hive_map_key_mapping_" + randomNameSuffix();
        String icebergTableName = "test_iceberg_map_key_mapping_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE hive.tpch." + hiveTableName + " (s ROW(id integer, m MAP(ROW(k integer), varchar))) WITH (format = 'ORC')");
            assertUpdate("INSERT INTO hive.tpch." + hiveTableName + " SELECT ROW(1, MAP(ARRAY[ROW(1), ROW(2)], ARRAY['x', 'y']))", 1);

            TableDataFile dataFile = getOnlyTableDataFile(hiveTableName);

            assertUpdate("CREATE TABLE " + icebergTableName + " (s ROW(id integer, m MAP(ROW(k integer), varchar))) WITH (format = 'ORC')");
            Table icebergTable = loadTable(icebergTableName);
            icebergTable.newAppend()
                    .appendFile(DataFiles.builder(icebergTable.spec())
                            .withPath(dataFile.path())
                            .withFileSizeInBytes(dataFile.fileSize())
                            .withRecordCount(1)
                            .withFormat(ORC)
                            .build())
                    .commit();
            icebergTable.updateProperties()
                    .set(DEFAULT_NAME_MAPPING,
                            """
                            [
                              {"field-id": 1, "names": ["s"], "fields": [
                                {"field-id": 2, "names": ["id"]},
                                {"field-id": 3, "names": ["m"], "fields": [
                                  {"field-id": 4, "names": ["key"]},
                                  {"field-id": 5, "names": ["value"]}]}]}
                            ]""")
                    .commit();

            // The map key field s.m.key.k has no ID because the mapping does not list it, and a map key cannot be read as missing
            assertQuery("SELECT s.id FROM " + icebergTableName, "VALUES 1");
            assertQueryFails("SELECT s.m FROM " + icebergTableName, "Map key of column s in file .* has fields without an Iceberg field ID.*");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS hive.tpch." + hiveTableName);
            assertUpdate("DROP TABLE IF EXISTS " + icebergTableName);
        }
    }

    @Test
    public void testPositionDeleteOnMigratedAvroFileWithPosColumn()
            throws Exception
    {
        // The file has a column named _pos, the name Iceberg gives the row position, and the reader matches the fields of a file without field IDs by name
        String hiveTableName = "test_hive_avro_pos_column_" + randomNameSuffix();
        String icebergTableName = "test_iceberg_avro_pos_column_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE hive.tpch." + hiveTableName + " (a integer, _pos bigint) WITH (format = 'AVRO')");
            assertUpdate("INSERT INTO hive.tpch." + hiveTableName + " VALUES (1, 100), (2, 101), (3, 102)", 3);
            TableDataFile dataFile = getOnlyTableDataFile(hiveTableName);

            assertUpdate("CREATE TABLE " + icebergTableName + " (a integer) WITH (format = 'AVRO')");
            Table icebergTable = loadTable(icebergTableName);
            assertThat(icebergTable.properties()).doesNotContainKey(DEFAULT_NAME_MAPPING);
            icebergTable.newAppend()
                    .appendFile(DataFiles.builder(icebergTable.spec())
                            .withPath(dataFile.path())
                            .withFileSizeInBytes(dataFile.fileSize())
                            .withRecordCount(3)
                            .withFormat(AVRO)
                            .build())
                    .commit();

            writePositionDeletes(icebergTable, PARQUET, dataFile.path(), 1L);

            // Without field IDs or a name mapping the data columns read as NULL, so only the row count shows which rows remain
            assertQuery("SELECT count(*) FROM " + icebergTableName, "VALUES 2");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS hive.tpch." + hiveTableName);
            assertUpdate("DROP TABLE IF EXISTS " + icebergTableName);
        }
    }

    @Test
    public void testAnalyzeAndOptimizeWithUppercasePhysicalColumn()
    {
        try (TestTable table = newTrinoTable("test_uppercase_analyze_optimize_", "(id integer)")) {
            String tableName = table.getName();
            loadTable(tableName).updateSchema()
                    .addColumn("UPPER_COL", Types.StringType.get())
                    .commit();

            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'alpha'), (2, 'beta')", 2);
            assertUpdate("INSERT INTO " + tableName + " VALUES (3, 'gamma')", 1);
            assertThat(getActiveFiles(tableName)).hasSize(2);

            assertQuerySucceeds("ANALYZE " + tableName);
            assertThat(computeActual("SHOW STATS FOR " + tableName).getMaterializedRows())
                    .anySatisfy(row -> {
                        assertThat(row.getField(0)).isEqualTo("upper_col");
                        assertThat(row.getField(2)).isEqualTo(3.0);
                    });

            Session singleWriterSession = Session.builder(getSession())
                    .setSystemProperty("task_min_writer_count", "1")
                    .build();
            assertUpdate(singleWriterSession, "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            assertThat(getActiveFiles(tableName)).hasSize(1);
            assertQuery("SELECT id, upper_col FROM " + tableName, "VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");
        }
    }

    private TableDataFile getOnlyTableDataFile(String hiveTableName)
    {
        MaterializedRow row = getOnlyElement(computeActual("SELECT DISTINCT \"$path\", \"$file_size\" FROM hive.tpch." + hiveTableName).getMaterializedRows());
        return new TableDataFile((String) row.getField(0), (long) row.getField(1));
    }

    private record TableDataFile(String path, long fileSize) {}

    @Test
    public void testOptimizingV2TableRemovesEqualityDeletesWhenWholeTableIsScanned()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_optimize_table_cleans_equality_delete_file_when_whole_table_is_scanned", "(LIKE nation) WITH (partitioning = ARRAY['regionkey'])")) {
            String tableName = table.getName();
            // Create multiple files per partition
            for (int nationKey = 0; nationKey < 25; nationKey++) {
                assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE nationkey = " + nationKey, 1);
            }
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));
            List<String> initialActiveFiles = getActiveFiles(tableName);
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey != 1");
            // nationkey is before the equality delete column in the table schema, comment is after
            assertQuery("SELECT nationkey, comment FROM " + tableName, "SELECT nationkey, comment FROM nation WHERE regionkey != 1");
            assertThat(loadTable(tableName).currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            List<String> updatedFiles = getActiveFiles(tableName);
            assertThat(updatedFiles).doesNotContain(initialActiveFiles.toArray(new String[0]));
        }
    }

    @Test
    public void testOptimizingV2TableDoesntRemoveEqualityDeletesWhenOnlyPartOfTheTableIsOptimized()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_optimize_table_with_equality_delete_file_for_different_partition_", "(LIKE nation) WITH (partitioning = ARRAY['regionkey'])")) {
            String tableName = table.getName();
            // Create multiple files per partition
            for (int nationKey = 0; nationKey < 25; nationKey++) {
                assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE nationkey = " + nationKey, 1);
            }
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            List<String> initialActiveFiles = getActiveFiles(tableName);
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE regionkey != 1");
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey != 1");
            // nationkey is before the equality delete column in the table schema, comment is after
            assertQuery("SELECT nationkey, comment FROM " + tableName, "SELECT nationkey, comment FROM nation WHERE regionkey != 1");
            assertThat(loadTable(tableName).currentSnapshot().summary()).containsEntry("total-equality-deletes", "1");
            List<String> updatedFiles = getActiveFiles(tableName);
            assertThat(updatedFiles).doesNotContain(initialActiveFiles.stream().filter(path -> !path.contains("regionkey=1")).toArray(String[]::new));
        }
    }

    @Test
    public void testOptimizePopulateSplitOffsets()
    {
        // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
        Session session = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                .build();

        try (TestTable table = newTrinoTable("test_optimize_split_offsets", "AS SELECT * FROM tpch.tiny.nation")) {
            assertUpdate(session, "ALTER TABLE " + table.getName() + " EXECUTE optimize");
            assertThat(computeActual("SELECT split_offsets FROM \"" + table.getName() + "$files\""))
                    .isEqualTo(resultBuilder(ImmutableList.of(new ArrayType(BIGINT)))
                            .row(ImmutableList.of(4L))
                            .build());
        }
    }

    @Test
    public void testOptimizeNotNullViolation()
            throws Exception
    {
        testOptimizeNotNullViolation(true, PARQUET, 0, false);
        testOptimizeNotNullViolation(false, PARQUET, 0, false);
        testOptimizeNotNullViolation(false, ORC, 0, true);
        testOptimizeNotNullViolation(false, ORC, 101, false);
    }

    private void testOptimizeNotNullViolation(boolean partitioned, FileFormat format, int nullableColumnsBeforeX, boolean metricsDisabled)
            throws Exception
    {
        String tableProperties = "format = '" + format.name() + "'";
        if (partitioned) {
            tableProperties += ", partitioning = ARRAY['x']";
        }
        String nullableColumns = IntStream.range(0, nullableColumnsBeforeX)
                .mapToObj(column -> "c" + column + " varchar, ")
                .collect(joining());
        String tableSchema = "(" + nullableColumns + "x INT NOT NULL)";
        try (TestTable table = newTrinoTable("test_optimize_not_null", tableSchema + " WITH (" + tableProperties + ")")) {
            BaseTable icebergTable = loadTable(table.getName());
            if (metricsDisabled) {
                icebergTable.updateProperties()
                        .set("write.metadata.metrics.default", "none")
                        .commit();
            }

            // Add data file with NULL value on NOT NULL column
            Schema nullableSchema = new Schema(icebergTable.schema().columns().stream()
                    .map(field -> Types.NestedField.optional(field.fieldId(), field.name(), field.type()))
                    .collect(toImmutableList()));
            GenericRecord record = GenericRecord.create(nullableSchema);
            nullableSchema.columns().forEach(field -> record.setField(field.name(), null));
            insertRecord(icebergTable, nullableSchema, record);
            insertRecord(icebergTable, nullableSchema, record);

            Location dataDirectory = Location.of(icebergTable.location()).appendPath("data");
            List<String> dataFiles = listFiles(dataDirectory);
            assertThat(dataFiles).hasSize(2);

            assertThat(query("SELECT x FROM " + table.getName()))
                    .matches("VALUES CAST(NULL AS integer), NULL");

            assertThat(query("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE")).failure()
                    .hasMessage("NULL value not allowed for NOT NULL column: x");
            assertEventually(() -> assertEqualsIgnoreOrder(listFiles(dataDirectory), dataFiles, "Data files after failed optimize"));

            assertThat(query("SELECT x FROM " + table.getName()))
                    .matches("VALUES CAST(NULL AS integer), NULL");
        }
    }

    private static void insertRecord(Table table, Schema schema, Record record)
            throws IOException
    {
        OutputFile outputFile = localOutput(table.location() + "/data/" + randomNameSuffix() + ".parquet");
        try (FileAppender<Record> writer = Parquet.write(outputFile)
                .schema(schema)
                .createWriterFunc(fileSchema -> InternalWriter.create(schema.asStruct(), fileSchema))
                .build()) {
            writer.add(record);
        }
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned())
                .withRecordCount(1)
                .withFileSizeInBytes(outputFile.toInputFile().getLength())
                .withPath(outputFile.location())
                .withFormat(FileFormat.PARQUET)
                .build();
        table.newAppend().appendFile(file).commit();
    }

    protected List<String> listFiles(Location location)
            throws IOException
    {
        ImmutableList.Builder<String> files = ImmutableList.builder();
        FileIterator listing = fileSystemFactory.create(SESSION).listFiles(location);
        while (listing.hasNext()) {
            files.add(listing.next().location().toString());
        }
        return files.build();
    }

    @Test
    public void testMergePopulateSplitOffsets()
    {
        try (TestTable table = newTrinoTable("test_merge_split_offsets", "AS SELECT * FROM tpch.tiny.nation")) {
            assertUpdate(
                    "MERGE INTO " + table.getName() + " t " +
                            "USING " + table.getName() + " s " +
                            "ON t.nationkey = s.nationkey " +
                            "WHEN MATCHED THEN UPDATE SET name = CONCAT(t.name, '_updated')",
                    25);

            // Verify that split_offsets are populated in the files
            MaterializedResult result = computeActual("SELECT split_offsets FROM \"" + table.getName() + "$files\"");
            assertThat(result.getRowCount()).isGreaterThan(0);
            for (MaterializedRow row : result.getMaterializedRows()) {
                assertThat((List<?>) row.getField(0)).isEqualTo(ImmutableList.of(4L));
            }
        }
    }

    @Test
    public void testMultipleEqualityDeletes()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_multiple_equality_deletes_", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");

            for (int i = 1; i < 3; i++) {
                writeEqualityDeleteToNationTable(
                        icebergTable,
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of("regionkey", Integer.toUnsignedLong(i)));
            }

            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE  (regionkey != 1L AND regionkey != 2L)");
        }
    }

    @Test
    public void testEqualityDeleteAppliesOnlyToCorrectDataVersion()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_multiple_equality_deletes_", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary().get("total-equality-deletes")).isEqualTo("0");

            for (int i = 1; i < 3; i++) {
                writeEqualityDeleteToNationTable(
                        icebergTable,
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of("regionkey", Integer.toUnsignedLong(i)));
            }

            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE  (regionkey != 1L AND regionkey != 2L)");

            // Reinsert the data for regionkey = 1. This should insert the data with a larger datasequence number and the delete file should not apply to it anymore.
            // Also delete something again so that the split has deletes and the delete logic is activated.
            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE regionkey = 1", 5);
            writeEqualityDeleteToNationTable(
                    icebergTable,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("regionkey", Integer.toUnsignedLong(3)));

            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE (regionkey != 2L AND regionkey != 3L)");
        }
    }

    @Test
    public void testMultipleEqualityDeletesWithEquivalentSchemas()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_multiple_equality_deletes_equivalent_schemas_", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            Schema deleteRowSchema = new Schema(ImmutableList.of("regionkey", "name").stream()
                    .map(name -> icebergTable.schema().findField(name))
                    .collect(toImmutableList()));
            List<Integer> equalityFieldIds = ImmutableList.of("regionkey", "name").stream()
                    .map(name -> deleteRowSchema.findField(name).fieldId())
                    .collect(toImmutableList());
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("regionkey", 1L, "name", "BRAZIL"),
                    deleteRowSchema,
                    equalityFieldIds);
            Schema equivalentDeleteRowSchema = new Schema(ImmutableList.of("name", "regionkey").stream()
                    .map(name -> icebergTable.schema().findField(name))
                    .collect(toImmutableList()));
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("name", "INDIA", "regionkey", 2L),
                    equivalentDeleteRowSchema,
                    equalityFieldIds);

            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE NOT ((regionkey = 1 AND name = 'BRAZIL') OR (regionkey = 2 AND name = 'INDIA'))");
        }
    }

    @Test
    public void testMultipleEqualityDeletesWithDifferentSchemas()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_multiple_equality_deletes_different_schemas_", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("regionkey", 1L, "name", "BRAZIL"),
                    Optional.of(ImmutableList.of("regionkey", "name")));
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("name", "ALGERIA"),
                    Optional.of(ImmutableList.of("name")));
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("regionkey", 2L),
                    Optional.of(ImmutableList.of("regionkey")));

            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE NOT ((regionkey = 1 AND name = 'BRAZIL') OR regionkey = 2 OR name = 'ALGERIA')");
        }
    }

    @Test
    public void testEqualityDeletesAcrossPartitions()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_equality_deletes_across_partitions_", "WITH (partitioning = ARRAY['partition']) AS SELECT 'part_1' as partition, * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " SELECT 'part_2' as partition, * FROM tpch.tiny.nation", 25);
            Table icebergTable = loadTable(tableName);
            PartitionData partitionData1 = PartitionData.fromJson("{\"partitionValues\":[\"part_1\"]}", new Type[] {Types.StringType.get()});
            PartitionData partitionData2 = PartitionData.fromJson("{\"partitionValues\":[\"part_2\"]}", new Type[] {Types.StringType.get()});
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.of(icebergTable.spec()),
                    Optional.of(partitionData1),
                    ImmutableMap.of("regionkey", 1L),
                    Optional.of(ImmutableList.of("regionkey")));
            // Delete from both partitions so internal code doesn't skip all deletion logic for second partition invalidating this test
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.of(icebergTable.spec()),
                    Optional.of(partitionData2),
                    ImmutableMap.of("regionkey", 2L),
                    Optional.of(ImmutableList.of("regionkey")));

            assertQuery("SELECT * FROM " + tableName, "SELECT 'part_1', * FROM nation WHERE regionkey <> 1 UNION ALL select 'part_2', * FROM NATION where regionkey <> 2");
        }
    }

    @Test
    public void testMultipleEqualityDeletesWithNestedFields()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_multiple_equality_deletes_nested_fields_", "(id BIGINT, root ROW(nested BIGINT, nested_other BIGINT))")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, row(10, 100))", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (2, row(20, 200))", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (2, row(20, 200))", 1);
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");

            List<String> deleteFileColumns = ImmutableList.of("root.nested");
            Schema deleteRowSchema = icebergTable.schema().select(deleteFileColumns);
            List<Integer> equalityFieldIds = ImmutableList.of("root.nested").stream()
                    .map(name -> deleteRowSchema.findField(name).fieldId())
                    .collect(toImmutableList());
            Types.StructType nestedStructType = (Types.StructType) deleteRowSchema.findField("root").type();
            Record nestedStruct = GenericRecord.create(nestedStructType);
            nestedStruct.setField("nested", 20L);
            for (int i = 1; i < 3; i++) {
                writeEqualityDeleteToNationTableWithDeleteColumns(
                        icebergTable,
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of("root", nestedStruct),
                        deleteRowSchema,
                        equalityFieldIds);
            }

            assertThat(query("SELECT * FROM " + tableName))
                    .matches("VALUES (BIGINT '1', CAST(row(10, 100) AS ROW(nested BIGINT, nested_other BIGINT)))");

            // verify that the equality delete is effective also when not specifying the corresponding column in the projection list
            assertThat(query("SELECT id FROM " + tableName))
                    .matches("VALUES BIGINT '1'");

            // verify equality deletes work with nested field in projection and WHERE clause
            assertThat(query("SELECT root.nested FROM " + tableName))
                    .matches("VALUES BIGINT '10'");
            assertThat(query("SELECT root.nested, root.nested_other FROM " + tableName))
                    .matches("VALUES (BIGINT '10', BIGINT '100')");
            assertThat(query("SELECT id FROM " + tableName + " WHERE root.nested = 10"))
                    .matches("VALUES BIGINT '1'");
            assertThat(query("SELECT id FROM " + tableName + " WHERE root.nested = 20"))
                    .returnsEmptyResult();

            // verify equality deletes work with nested field and querying metadata columns
            assertThat(query("SELECT \"$path\" IS NOT NULL FROM " + tableName))
                    .matches("VALUES true");
            assertThat(query("SELECT root.nested, \"$path\" IS NOT NULL FROM " + tableName))
                    .matches("VALUES (BIGINT '10', true)");
            assertThat(query("SELECT \"$path\" IS NOT NULL, root.nested FROM " + tableName))
                    .matches("VALUES (true, BIGINT '10')");
        }
    }

    @Test
    public void testEqualityDeleteWithSiblingNestedFields()
            throws Exception
    {
        for (FileFormat deleteFileFormat : ImmutableList.of(PARQUET, ORC, AVRO)) {
            try (TestTable table = newTrinoTable("test_equality_delete_sibling_nested_fields_", "(id BIGINT, root ROW(nested_a BIGINT, nested_b BIGINT, nested_other BIGINT))")) {
                String tableName = table.getName();
                assertUpdate(
                        "INSERT INTO " + tableName + " VALUES " +
                                "(1, ROW(10, 100, 1000)), " +
                                "(2, ROW(10, 200, 2000)), " +
                                "(3, ROW(20, 100, 3000)), " +
                                "(4, ROW(20, 200, 4000))",
                        4);
                Table icebergTable = loadTable(tableName);

                List<String> deleteFileColumns = ImmutableList.of("root.nested_a", "root.nested_b");
                Schema deleteRowSchema = icebergTable.schema().select(deleteFileColumns);
                List<Integer> equalityFieldIds = deleteFileColumns.stream()
                        .map(name -> deleteRowSchema.findField(name).fieldId())
                        .collect(toImmutableList());
                Record nestedStruct = GenericRecord.create((Types.StructType) deleteRowSchema.findField("root").type());
                nestedStruct.setField("nested_a", 10L);
                nestedStruct.setField("nested_b", 100L);
                writeEqualityDeleteForTableWithSchema(
                        icebergTable,
                        fileSystemFactory,
                        deleteFileFormat,
                        Optional.empty(),
                        Optional.empty(),
                        deleteRowSchema,
                        equalityFieldIds,
                        ImmutableMap.of("root", nestedStruct));

                // Rows that match only one of the two fields stay
                assertThat(query("SELECT id FROM " + tableName))
                        .matches("VALUES BIGINT '2', BIGINT '3', BIGINT '4'");
                assertThat(query("SELECT root.nested_other FROM " + tableName))
                        .matches("VALUES BIGINT '2000', BIGINT '3000', BIGINT '4000'");
                assertThat(query("SELECT root.nested_b, id FROM " + tableName))
                        .matches("VALUES (BIGINT '200', BIGINT '2'), (BIGINT '100', BIGINT '3'), (BIGINT '200', BIGINT '4')");
                assertThat(query("SELECT root.nested_other, root.nested_a FROM " + tableName + " WHERE root.nested_b = 100"))
                        .matches("VALUES (BIGINT '3000', BIGINT '20')");
            }
        }
    }

    @Test
    public void testEqualityDeletesWithDistinctNestedKeys()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_equality_deletes_distinct_nested_keys_", "(id BIGINT, root ROW(nested BIGINT))")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, row(10)), (2, row(20)), (3, row(30))", 3);
            Table icebergTable = loadTable(tableName);

            Schema deleteRowSchema = icebergTable.schema().select("root.nested");
            List<Integer> equalityFieldIds = ImmutableList.of(deleteRowSchema.findField("root.nested").fieldId());
            for (long key : ImmutableList.of(20L, 30L)) {
                Record nestedStruct = GenericRecord.create((Types.StructType) deleteRowSchema.findField("root").type());
                nestedStruct.setField("nested", key);
                writeEqualityDeleteToNationTableWithDeleteColumns(
                        icebergTable,
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of("root", nestedStruct),
                        deleteRowSchema,
                        equalityFieldIds);
            }

            assertThat(query("SELECT id FROM " + tableName))
                    .matches("VALUES BIGINT '1'");
        }
    }

    @Test
    public void testEqualityDeleteOnNestedKeyWithComment()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_equality_delete_nested_key_with_comment_", "(id BIGINT, root ROW(nested BIGINT))")) {
            String tableName = table.getName();
            // the handle built for the equality delete key carries the field comment, the one built for the query projection does not
            loadTable(tableName).updateSchema()
                    .updateColumnDoc("root.nested", "key comment")
                    .commit();
            // single INSERT so both rows share one data file and the equality delete is applied to it
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, row(10)), (2, row(20))", 2);

            Table icebergTable = loadTable(tableName);
            Schema deleteRowSchema = icebergTable.schema().select("root.nested");
            Record root = GenericRecord.create(deleteRowSchema.findField("root").type().asStructType());
            root.setField("nested", 20L);
            writeEqualityDeleteToNationTableWithDeleteColumns(
                    icebergTable,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("root", root),
                    deleteRowSchema,
                    ImmutableList.of(deleteRowSchema.findField("root.nested").fieldId()));

            assertThat(query("SELECT id FROM " + tableName))
                    .matches("VALUES BIGINT '1'");
            assertThat(query("SELECT root.nested FROM " + tableName))
                    .matches("VALUES BIGINT '10'");
            assertThat(query("SELECT id, root.nested FROM " + tableName))
                    .matches("VALUES (BIGINT '1', BIGINT '10')");
        }
    }

    @Test
    public void testEqualityDeleteKeyIdCollidingWithPartitionFieldId()
            throws Exception
    {
        // Partition field ids start at 1000, so bucket(c1) shares its id with the equality delete key c1000
        String columns = IntStream.rangeClosed(1, 1000)
                .mapToObj(i -> "c" + i + " integer")
                .collect(Collectors.joining(", "));
        String ones = "1, ".repeat(999);
        try (TestTable table = newTrinoTable("test_equality_delete_partition_field_id_collision_", "(" + columns + ")")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (" + ones + "42), (" + ones + "7)", 2);
            writeEqualityDeleteToNationTable(loadTable(tableName), Optional.empty(), Optional.empty(), ImmutableMap.of("c1000", 42));
            // Partition after writing the unpartitioned delete, so it still applies to the data file
            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['bucket(c1, 4)']");

            // The key column must be read for the delete even though a partition field with its id is projected
            assertThat(query("SELECT \"$partition\".c1_bucket FROM " + tableName))
                    .matches("VALUES CAST(NULL AS INTEGER)");
        }
    }

    @Test
    public void testPartitionFieldNameSuffixCollidingWithExplicitName()
    {
        try (TestTable table = newTrinoTable("test_partition_field_name_suffix_", "(x integer, y integer)")) {
            // Fields 1000 and 1001 are both named p, and field 1002 is explicitly named p_1000
            BaseTable icebergTable = loadTable(table.getName());
            icebergTable.updateSpec().addField("p", bucket("x", 4)).commit();
            icebergTable.updateSpec().removeField("p").commit();
            icebergTable.updateSpec().addField("p", ref("x")).commit();
            icebergTable.updateSpec().addField("p_1000", ref("y")).commit();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 20)", 1);

            assertQuery("SELECT partition.p_1000_1000, partition.p, partition.p_1000 FROM \"" + table.getName() + "$partitions\"", "VALUES (NULL, 2, 20)");
            assertQuery("SELECT \"$partition\".p_1000_1000, \"$partition\".p, \"$partition\".p_1000 FROM " + table.getName(), "VALUES (NULL, 2, 20)");
        }
    }

    @Test
    public void testEqualityDeletesWithStructColumnAsKey()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_equality_deletes_struct_key_", "(id BIGINT, root ROW(a VARCHAR, b VARCHAR, c VARCHAR))")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, row('x1', 'y1', 'z1'))", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (2, row('x2', 'y2', 'z2'))", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (3, row('x3', 'y3', 'z3'))", 1);
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");

            List<String> deleteFileColumns = ImmutableList.of("root");
            Schema deleteRowSchema = icebergTable.schema().select(deleteFileColumns);
            List<Integer> equalityFieldIds = deleteFileColumns.stream()
                    .map(name -> deleteRowSchema.findField(name).fieldId())
                    .collect(toImmutableList());
            Types.StructType structType = (Types.StructType) deleteRowSchema.findField("root").type();

            for (Map<String, String> deletedValues : ImmutableList.of(
                    ImmutableMap.of("a", "x2", "b", "y2", "c", "z2"),
                    ImmutableMap.of("a", "x3", "b", "y3", "c", "z3"))) {
                Record structRecord = GenericRecord.create(structType);
                deletedValues.forEach(structRecord::setField);
                writeEqualityDeleteToNationTableWithDeleteColumns(
                        icebergTable,
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of("root", structRecord),
                        deleteRowSchema,
                        equalityFieldIds);
            }

            assertThat(query("SELECT * FROM " + tableName))
                    .matches("VALUES (BIGINT '1', CAST(row('x1', 'y1', 'z1') AS ROW(a VARCHAR, b VARCHAR, c VARCHAR)))");

            // verify that the equality delete is effective when not specifying the corresponding column in the projection list
            assertThat(query("SELECT id FROM " + tableName))
                    .matches("VALUES BIGINT '1'");

            // verify that the equality delete is effective when only a subfield of the struct key is projected
            assertThat(query("SELECT root.b FROM " + tableName))
                    .matches("VALUES CAST('y1' AS VARCHAR)");
        }
    }

    @Test
    public void testOptimizingWholeTableRemovesEqualityDeletes()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_optimizing_whole_table_removes_eq_deletes_", "WITH (partitioning = ARRAY['nationkey']) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey != 1 OR nationkey != 1");
            assertThat(loadTable(tableName).currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
        }
    }

    @Test
    public void testOptimizingV2TableWithEmptyPartitionSpec()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_optimize_table_with_global_equality_delete_file_", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            writeEqualityDeleteToNationTable(icebergTable);
            List<String> initialActiveFiles = getActiveFiles(tableName);
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey != 1");
            // nationkey is before the equality delete column in the table schema, comment is after
            assertQuery("SELECT nationkey, comment FROM " + tableName, "SELECT nationkey, comment FROM nation WHERE regionkey != 1");
            assertThat(loadTable(tableName).currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            List<String> updatedFiles = getActiveFiles(tableName);
            assertThat(updatedFiles).doesNotContain(initialActiveFiles.toArray(new String[0]));
        }
    }

    @Test
    public void testOptimizingPartitionsOfV2TableWithGlobalEqualityDeleteFile()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_optimize_partitioned_table_with_global_equality_delete_file_", "(LIKE nation) WITH (partitioning = ARRAY['regionkey'])")) {
            String tableName = table.getName();
            // Create multiple files per partition
            for (int nationKey = 0; nationKey < 25; nationKey++) {
                assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE nationkey = " + nationKey, 1);
            }
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));
            List<String> initialActiveFiles = getActiveFiles(tableName);
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey != 1");
            assertUpdate("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE WHERE regionkey != 1");
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey != 1");
            // nationkey is before the equality delete column in the table schema, comment is after
            assertQuery("SELECT nationkey, comment FROM " + tableName, "SELECT nationkey, comment FROM nation WHERE regionkey != 1");
            assertThat(loadTable(tableName).currentSnapshot().summary()).containsEntry("total-equality-deletes", "1");
            List<String> updatedFiles = getActiveFiles(tableName);
            assertThat(updatedFiles)
                    .doesNotContain(initialActiveFiles.stream()
                            .filter(path -> !path.contains("regionkey=1"))
                            .toArray(String[]::new));
        }
    }

    @Test
    public void testOptimizingWholeTableRemovesDeleteFiles()
            throws Exception
    {
        try (TestTable testTable = newTrinoTable("test_optimize_removes_obsolete_delete_files_", "AS SELECT * FROM tpch.tiny.nation")) {
            assertUpdate("DELETE FROM " + testTable.getName() + " WHERE regionkey % 2 = 0", 15);
            Table icebergTable = loadTable(testTable.getName());
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT * FROM nation WHERE regionkey != 1 AND regionkey % 2 = 1");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + POSITION_DELETES.id(), "VALUES 1");
            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 1");

            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + POSITION_DELETES.id(), "VALUES 0");
            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 0");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT * FROM nation WHERE regionkey != 1 AND regionkey % 2 = 1");
        }
    }

    @Test
    public void testOptimizePartitionRemovesPartitionScopedEqualityDeletes()
            throws Exception
    {
        try (TestTable testTable = newTrinoTable("test_optimize_partition_eq_deletes_", "WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.tiny.nation")) {
            Table icebergTable = loadTable(testTable.getName());
            // Write a partition-scoped equality delete for regionkey=1
            writeEqualityDeleteToNationTable(icebergTable, Optional.of(icebergTable.spec()), Optional.of(new PartitionData(new Long[] {1L})));

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 1");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT * FROM nation WHERE regionkey != 1");

            // OPTIMIZE only partition regionkey=1 — partition-scoped equality delete should be cleaned up
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE WHERE regionkey = 1");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 0");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT * FROM nation WHERE regionkey != 1");
        }
    }

    @Test
    public void testOptimizeWithInnerPartitionPredicateRemovesPartitionScopedEqualityDeletes()
            throws Exception
    {
        try (TestTable testTable = newTrinoTable("test_optimize_multi_partition_eq_deletes_", "(country VARCHAR, age INT, name VARCHAR) WITH (partitioning = ARRAY['country', 'age'])")) {
            assertQuerySucceeds("INSERT INTO " + testTable.getName() + " VALUES ('US', 30, 'John'), ('US', 30, 'Bob'), ('US', 20, 'Alice'), ('CA', 30, 'Carol'), ('CA', 30, 'John'), ('CA', 15, 'Sarah'), ('UK', 30, 'Tom')");
            Table icebergTable = loadTable(testTable.getName());
            // Write a partition-scoped equality delete for age=30 in each country partition
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.of(icebergTable.spec()),
                    Optional.of(new PartitionData(new Object[] {"US", 30})),
                    ImmutableMap.of("name", "John"),
                    Optional.empty());
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.of(icebergTable.spec()),
                    Optional.of(new PartitionData(new Object[] {"CA", 30})),
                    ImmutableMap.of("name", "John"),
                    Optional.empty());

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 2");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT CAST(country AS VARCHAR), CAST(age AS INT), CAST(name AS VARCHAR) FROM (VALUES('US', 30, 'Bob'), ('US', 20, 'Alice'), ('CA', 30, 'Carol'), ('CA', 15, 'Sarah'), ('UK', 30, 'Tom')) AS t(country, age, name)");

            // OPTIMIZE only partition age=25 - no delete files there to clean up
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE WHERE age = 25");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 2");

            // OPTIMIZE with predicate not directly matching partition column should fail
            assertThatThrownBy(() -> getQueryRunner().execute("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE WHERE age % 30 = 0"))
                    .isInstanceOf(QueryFailedException.class)
                    .hasMessage("Unexpected FilterNode found in plan; probably connector was not able to handle provided WHERE expression");

            // OPTIMIZE only partition age=30 — partition-scoped equality delete for US/30 AND CA/30 should be cleaned up
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE WHERE age = 30");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 0");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT CAST(country AS VARCHAR), CAST(age AS INT), CAST(name AS VARCHAR) FROM (VALUES('US', 30, 'Bob'), ('US', 20, 'Alice'), ('CA', 30, 'Carol'), ('CA', 15, 'Sarah'), ('UK', 30, 'Tom')) AS t(country, age, name)");
        }
    }

    @Test
    public void testOptimizeWithOuterPartitionRemovesPartitionScopedEqualityDeletes()
            throws Exception
    {
        try (TestTable testTable = newTrinoTable("test_optimize_multi_partition_eq_deletes_", "(country VARCHAR, age INT, name VARCHAR) WITH (partitioning = ARRAY['country', 'age'])")) {
            assertQuerySucceeds("INSERT INTO " + testTable.getName() + " VALUES ('US', 30, 'John'), ('US', 30, 'Bob'), ('US', 20, 'Alice'), ('CA', 30, 'Carol'), ('CA', 30, 'John'), ('CA', 15, 'Sarah'), ('UK', 30, 'Tom')");
            Table icebergTable = loadTable(testTable.getName());
            // Write a partition-scoped equality delete for age=30 in each country partition
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.of(icebergTable.spec()),
                    Optional.of(new PartitionData(new Object[] {"US", 30})),
                    ImmutableMap.of("name", "John"),
                    Optional.empty());
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.of(icebergTable.spec()),
                    Optional.of(new PartitionData(new Object[] {"CA", 30})),
                    ImmutableMap.of("name", "John"),
                    Optional.empty());

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 2");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT CAST(country AS VARCHAR), CAST(age AS INT), CAST(name AS VARCHAR) FROM (VALUES('US', 30, 'Bob'), ('US', 20, 'Alice'), ('CA', 30, 'Carol'), ('CA', 15, 'Sarah'), ('UK', 30, 'Tom')) AS t(country, age, name)");

            // OPTIMIZE only partition country='UK' - no delete files there to clean up
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE WHERE country = 'UK'");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 2");

            // OPTIMIZE only partition country='US' — partition-scoped equality delete for US should be cleaned up,
            // but the CA partition's equality delete should remain
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE WHERE country = 'US'");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 1");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT CAST(country AS VARCHAR), CAST(age AS INT), CAST(name AS VARCHAR) FROM (VALUES('US', 30, 'Bob'), ('US', 20, 'Alice'), ('CA', 30, 'Carol'), ('CA', 15, 'Sarah'), ('UK', 30, 'Tom')) AS t(country, age, name)");
        }
    }

    @Test
    public void testOptimizeWithGlobalEqualityDelete()
            throws Exception
    {
        try (TestTable testTable = newTrinoTable("test_optimize_global_eq_deletes_", "WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.tiny.nation")) {
            BaseTable icebergTable = loadTable(testTable.getName());

            // Evolve partition spec to unpartitioned so that the equality delete is stored
            // with an unpartitioned spec — making it a global delete
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " SET PROPERTIES partitioning = DEFAULT");

            // delete on soon-to-be partition column
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("regionkey", 1L),
                    Optional.of(ImmutableList.of("regionkey")));

            // delete on regular column
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of("name", "ETHIOPIA"),
                    Optional.of(ImmutableList.of("name")));

            // Evolve partition spec back to partitioned by regionkey
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " SET PROPERTIES partitioning = ARRAY['regionkey']");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 2");

            // Verify the global equality delete is applied across all partitions
            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT * FROM nation WHERE regionkey != 1 AND name != 'ETHIOPIA'");

            // OPTIMIZE only partition regionkey=1 — global equality delete must NOT be cleaned up
            // because it is stored with an unpartitioned spec and applies across all partitions
            assertQuerySucceeds("ALTER TABLE " + testTable.getName() + " EXECUTE OPTIMIZE WHERE regionkey = 1");

            assertQuery("SELECT count(*) FROM \"" + testTable.getName() + "$files\" WHERE content = " + EQUALITY_DELETES.id(), "VALUES 2");

            assertThat(query("SELECT * FROM " + testTable.getName()))
                    .matches("SELECT * FROM nation WHERE regionkey != 1 AND name != 'ETHIOPIA'");
        }
    }

    @Test
    public void testUpgradeTableToV2FromTrino()
    {
        try (TestTable table = newTrinoTable("test_upgrade_table_to_v2_from_trino_", "WITH (format_version = 1) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            assertThat(formatVersion(loadTable(tableName))).isEqualTo(1);
            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format_version = 2");
            assertThat(formatVersion(loadTable(tableName))).isEqualTo(2);
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        }
    }

    @Test
    public void testDowngradingV2TableToV1Fails()
    {
        try (TestTable table = newTrinoTable("test_downgrading_v2_table_to_v1_fails_", "WITH (format_version = 2) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            assertThat(formatVersion(loadTable(tableName))).isEqualTo(2);
            assertThat(query("ALTER TABLE " + tableName + " SET PROPERTIES format_version = 1"))
                    .failure()
                    .hasMessage("Failed to set new property values")
                    .rootCause()
                    .hasMessage("Cannot downgrade v2 table to v1");
        }
    }

    @Test
    public void testUpgradingToInvalidVersionFails()
    {
        try (TestTable table = newTrinoTable("test_upgrading_to_invalid_version_fails_", "WITH (format_version = 2) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            assertThat(formatVersion(loadTable(tableName))).isEqualTo(2);
            assertThat(query("ALTER TABLE " + tableName + " SET PROPERTIES format_version = 42"))
                    .failure().hasMessage("line 1:79: Unable to set catalog 'iceberg' table property 'format_version' to [42]: format_version must be between 1 and 3");
        }
    }

    @Test
    public void testUpdatingAllTableProperties()
    {
        try (TestTable testTable = newTrinoTable("test_updating_all_table_properties_", "WITH (format_version = 1, format = 'ORC') AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = testTable.getName();
            BaseTable table = loadTable(tableName);
            assertThat(formatVersion(table)).isEqualTo(1);
            assertThat(table.properties().get(TableProperties.DEFAULT_FILE_FORMAT).equalsIgnoreCase("ORC")).isTrue();
            assertThat(table.spec().isUnpartitioned()).isTrue();

            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format_version = 2, partitioning = ARRAY['regionkey'], format = 'PARQUET', sorted_by = ARRAY['comment']");
            table = loadTable(tableName);
            assertThat(formatVersion(table)).isEqualTo(2);
            assertThat(table.properties().get(TableProperties.DEFAULT_FILE_FORMAT).equalsIgnoreCase("PARQUET")).isTrue();
            assertThat(table.spec().isPartitioned()).isTrue();
            List<PartitionField> partitionFields = table.spec().fields();
            assertThat(partitionFields).hasSize(1);
            assertThat(partitionFields.get(0).name()).isEqualTo("regionkey");
            assertThat(partitionFields.get(0).transform().isIdentity()).isTrue();
            assertThat(table.sortOrder().isSorted()).isTrue();
            List<SortField> sortFields = table.sortOrder().fields();
            assertThat(sortFields).hasSize(1);
            assertThat(getOnlyElement(sortFields).sourceId()).isEqualTo(table.schema().findField("comment").fieldId());
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        }
    }

    @Test
    public void testUnsettingAllTableProperties()
    {
        try (TestTable testTable = newTrinoTable(
                "test_unsetting_all_table_properties_",
                "WITH (format_version = 1, format = 'PARQUET', partitioning = ARRAY['regionkey'], sorted_by = ARRAY['comment']) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = testTable.getName();
            BaseTable table = loadTable(tableName);
            assertThat(formatVersion(table)).isEqualTo(1);
            assertThat(table.properties().get(TableProperties.DEFAULT_FILE_FORMAT).equalsIgnoreCase("PARQUET")).isTrue();
            assertThat(table.spec().isPartitioned()).isTrue();
            List<PartitionField> partitionFields = table.spec().fields();
            assertThat(partitionFields).hasSize(1);
            assertThat(partitionFields.get(0).name()).isEqualTo("regionkey");
            assertThat(partitionFields.get(0).transform().isIdentity()).isTrue();

            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format_version = DEFAULT, format = DEFAULT, partitioning = DEFAULT, sorted_by = DEFAULT");
            table = loadTable(tableName);
            assertThat(formatVersion(table)).isEqualTo(2);
            assertThat(table.properties().get(TableProperties.DEFAULT_FILE_FORMAT).equalsIgnoreCase("PARQUET")).isTrue();
            assertThat(table.spec().isUnpartitioned()).isTrue();
            assertThat(table.sortOrder().isUnsorted()).isTrue();
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        }
    }

    @Test
    public void testDeletingEntireFile()
    {
        try (TestTable table = newTrinoTable("test_deleting_entire_file_", "AS SELECT * FROM tpch.tiny.nation WITH NO DATA")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE regionkey = 1", "SELECT count(*) FROM nation WHERE regionkey = 1");
            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE regionkey != 1", "SELECT count(*) FROM nation WHERE regionkey != 1");

            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(2);
            assertUpdate("DELETE FROM " + tableName + " WHERE regionkey <= 2", "SELECT count(*) FROM nation WHERE regionkey <= 2");
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey > 2");
            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(2);
        }
    }

    @Test
    public void testDeletingEntireFileFromPartitionedTable()
    {
        try (TestTable table = newTrinoTable("test_deleting_entire_file_from_partitioned_table_", "(a INT, b INT) WITH (partitioning = ARRAY['a'])")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 1), (1, 3), (1, 5), (2, 1), (2, 3), (2, 5)", 6);
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 2), (1, 4), (1, 6), (2, 2), (2, 4), (2, 6)", 6);

            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(4);
            assertUpdate("DELETE FROM " + tableName + " WHERE b % 2 = 0", 6);
            assertQuery("SELECT * FROM " + tableName, "VALUES (1, 1), (1, 3), (1, 5), (2, 1), (2, 3), (2, 5)");
            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(4);
        }
    }

    @Test
    public void testDeletingEntireFileWithNonTupleDomainConstraint()
    {
        try (TestTable table = newTrinoTable("test_deleting_entire_file_with_non_tuple_domain_constraint_", "AS SELECT * FROM tpch.tiny.nation WITH NO DATA")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE regionkey = 1", "SELECT count(*) FROM nation WHERE regionkey = 1");
            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation WHERE regionkey != 1", "SELECT count(*) FROM nation WHERE regionkey != 1");

            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(2);
            assertUpdate("DELETE FROM " + tableName + " WHERE regionkey % 2 = 1", "SELECT count(*) FROM nation WHERE regionkey % 2 = 1");
            assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation WHERE regionkey % 2 = 0");
            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(2);
        }
    }

    @Test
    public void testDeletingEntireFileWithMultipleSplits()
    {
        String tableName = "test_deleting_entire_file_with_multiple_splits" + randomNameSuffix();
        assertUpdate(
                Session.builder(getSession()).setCatalogSessionProperty("iceberg", "orc_writer_max_stripe_rows", "5").build(),
                "CREATE TABLE " + tableName + " WITH (format = 'ORC') AS SELECT * FROM tpch.tiny.nation",
                25);
        // Set the split size to a small number of bytes so each ORC stripe gets its own split
        this.loadTable(tableName).updateProperties().set(SPLIT_SIZE, "100").commit();

        assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(1);
        // Ensure only one snapshot is committed to the table
        long initialSnapshotId = (long) computeScalar("SELECT snapshot_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES");
        assertUpdate("DELETE FROM " + tableName + " WHERE regionkey < 10", 25);
        long parentSnapshotId = (long) computeScalar("SELECT parent_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES");
        assertThat(initialSnapshotId).isEqualTo(parentSnapshotId);
        assertThat(query("SELECT * FROM " + tableName)).returnsEmptyResult();
        assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(1);
    }

    @Test
    public void testDeleteFromAvroFileWithMultipleSplits()
            throws Exception
    {
        // A column renamed to _pos, the name Iceberg gives the row position, has that name in the table but not in the file
        try (TestTable table = newTrinoTable("test_delete_avro_multiple_splits_", "WITH (format = 'AVRO') AS SELECT *, custkey AS custkey_copy FROM tpch.tiny.orders WITH NO DATA")) {
            String tableName = table.getName();
            Session singleWriterSession = Session.builder(getSession())
                    .setSystemProperty("task_min_writer_count", "1")
                    .build();
            assertUpdate(singleWriterSession, "INSERT INTO " + tableName + " SELECT *, custkey FROM tpch.tiny.orders", "SELECT count(*) FROM orders");
            assertUpdate("ALTER TABLE " + tableName + " RENAME COLUMN custkey_copy TO _pos");

            MaterializedRow dataFile = getOnlyElement(computeActual("SELECT file_path, file_size_in_bytes FROM \"" + tableName + "$files\"").getMaterializedRows());
            String dataFilePath = (String) dataFile.getField(0);
            Session smallSplitSession = Session.builder(getSession())
                    .setCatalogSessionProperty(ICEBERG_CATALOG, "max_split_size", "100kB")
                    .build();
            // At least five splits read the file
            assertThat((long) dataFile.getField(1)).isGreaterThan(4 * 100 * 1024);

            // Another engine deletes rows by their position in the file, which Iceberg's own reader gives
            Table icebergTable = loadTable(tableName);
            List<Long> orderKeysByPosition;
            try (CloseableIterable<Record> records = IcebergGenerics.read(icebergTable).select("orderkey").build()) {
                orderKeysByPosition = Streams.stream(records)
                        .map(record -> (Long) record.getField("orderkey"))
                        .collect(toImmutableList());
            }
            int middlePosition = orderKeysByPosition.size() / 2;
            int lastPosition = orderKeysByPosition.size() - 1;

            writePositionDeletes(icebergTable, PARQUET, dataFilePath, middlePosition, lastPosition);

            String remainingOrders = "orderkey NOT IN (%s, %s)".formatted(orderKeysByPosition.get(middlePosition), orderKeysByPosition.get(lastPosition));
            assertQuery(smallSplitSession, "SELECT * FROM " + tableName, "SELECT *, custkey FROM orders WHERE " + remainingOrders);

            assertUpdate(smallSplitSession, "DELETE FROM " + tableName + " WHERE custkey <= 100", "SELECT count(*) FROM orders WHERE custkey <= 100 AND " + remainingOrders);
            assertQuery(smallSplitSession, "SELECT * FROM " + tableName, "SELECT *, custkey FROM orders WHERE custkey > 100 AND " + remainingOrders);
        }
    }

    @Test
    public void testOptimizeTableAfterDeleteWithSmallSplitSize()
    {
        try (TestTable table = newTrinoTable("test_optimize_with_small_split_size_", "(regionkey integer, country varchar, description varchar)")) {
            String tableName = table.getName();
            // Cap row-group size so a single Parquet file contains multiple row groups and splits under a small split size
            Session smallRowGroupSession = Session.builder(getSession())
                    .setCatalogSessionProperty("iceberg", "parquet_writer_row_group_max_row_count", "1000")
                    .setSystemProperty("task_min_writer_count", "1")
                    .build();
            assertUpdate(
                    smallRowGroupSession,
                    "INSERT INTO " + tableName + " SELECT (x % 3) + 1, 'country_' || CAST(x AS varchar), 'desc_' || CAST(x AS varchar) FROM UNNEST(sequence(1, 3000)) t(x)",
                    3000);

            List<String> initialFiles = getActiveFiles(tableName);
            assertThat(initialFiles).hasSize(1);

            Session singleWriterSession = Session.builder(getSession())
                    .setSystemProperty("task_min_writer_count", "1")
                    .build();
            assertUpdate(singleWriterSession, "DELETE FROM " + tableName + " WHERE regionkey = 1", 1000);
            assertUpdate(singleWriterSession, "DELETE FROM " + tableName + " WHERE regionkey = 2", 1000);

            long currentSnapshotId = loadTable(tableName).currentSnapshot().snapshotId();
            int deleteFilesBeforeOptimize = Integer.parseInt(
                    (String) computeScalar("SELECT summary['total-delete-files'] FROM \"" + tableName + "$snapshots\" WHERE snapshot_id = " + currentSnapshotId));
            assertThat(deleteFilesBeforeOptimize).isGreaterThanOrEqualTo(2);

            // Set a small split size so each row group becomes its own scan task when OPTIMIZE reads the file with delete files
            loadTable(tableName).updateProperties().set(SPLIT_SIZE, "100").commit();
            assertThat(loadTable(tableName).newScan().planTasks()).hasSizeGreaterThan(1);

            // Use a single writer so OPTIMIZE compacts all surviving rows into one file
            assertUpdate(singleWriterSession, "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");

            List<String> updatedFiles = getActiveFiles(tableName);
            assertThat(updatedFiles)
                    .hasSize(1)
                    .isNotEqualTo(initialFiles);
            long optimizedSnapshotId = loadTable(tableName).currentSnapshot().snapshotId();
            assertQuery(
                    "SELECT summary['total-delete-files'] FROM \"" + tableName + "$snapshots\" WHERE snapshot_id = " + optimizedSnapshotId,
                    "VALUES '0'");

            assertQuery(
                    "SELECT count(*), count(DISTINCT country), min(regionkey), max(regionkey) FROM " + tableName,
                    "VALUES (1000, 1000, 3, 3)");
        }
    }

    @Test
    public void testMultipleDeletes()
    {
        // Deletes only remove entire data files from the table if the whole file is removed in a single operation
        try (TestTable table = newTrinoTable("test_multiple_deletes_cleanup_", "AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(1);
            // Ensure only one snapshot is committed to the table
            long initialSnapshotId = (long) computeScalar("SELECT snapshot_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES");
            assertUpdate("DELETE FROM " + tableName + " WHERE regionkey % 2 = 1", "SELECT count(*) FROM nation WHERE regionkey % 2 = 1");
            long parentSnapshotId = (long) computeScalar("SELECT parent_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES");
            assertThat(initialSnapshotId).isEqualTo(parentSnapshotId);

            assertUpdate("DELETE FROM " + tableName + " WHERE regionkey % 2 = 0", "SELECT count(*) FROM nation WHERE regionkey % 2 = 0");
            assertThat(query("SELECT * FROM " + tableName)).returnsEmptyResult();
            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(1);
        }
    }

    @Test
    public void testDeletingEntirePartitionedTable()
    {
        try (TestTable table = newTrinoTable("test_deleting_entire_partitioned_table_", "WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();

            assertThat(this.loadTable(tableName).newScan().planFiles()).hasSize(5);
            assertUpdate("DELETE FROM " + tableName + " WHERE regionkey < 10", "SELECT count(*) FROM nation WHERE regionkey < 10");
            assertThat(this.loadTable(tableName).newScan().planFiles()).isEmpty();
            assertUpdate("DELETE FROM " + tableName + " WHERE regionkey < 10");
            assertThat(query("SELECT * FROM " + tableName)).returnsEmptyResult();
            assertThat(this.loadTable(tableName).newScan().planFiles()).isEmpty();
        }
    }

    @Test
    public void testFilesTable()
            throws Exception
    {
        String tableName = "test_files_table_" + randomNameSuffix();
        String tableLocation = "local:///" + tableName;
        assertUpdate("CREATE TABLE " + tableName + " WITH (location = '" + tableLocation + "', format_version = 2) AS SELECT * FROM tpch.tiny.nation", 25);
        BaseTable table = loadTable(tableName);
        Metrics metrics = new Metrics(
                10L,
                ImmutableMap.of(1, 2L, 2, 3L),
                ImmutableMap.of(1, 5L, 2, 3L, 3, 2L),
                ImmutableMap.of(1, 0L, 2, 2L),
                ImmutableMap.of(4, 1L),
                ImmutableMap.of(1, ByteBuffer.allocate(8).order(LITTLE_ENDIAN).putLong(0, 0L)),
                ImmutableMap.of(1, ByteBuffer.allocate(8).order(LITTLE_ENDIAN).putLong(0, 4L)));
        // Creating a simulated data file to verify the non-null values in the $files table
        DataFile dataFile = DataFiles.builder(PartitionSpec.unpartitioned())
                .withFormat(ORC)
                .withPath(tableLocation + "/data/test_files_table.orc")
                .withFileSizeInBytes(1234)
                .withMetrics(metrics)
                .withSplitOffsets(ImmutableList.of(4L))
                .withEncryptionKeyMetadata(ByteBuffer.wrap("Trino".getBytes(UTF_8)))
                .build();
        table.newAppend().appendFile(dataFile).commit();
        writeEqualityDeleteToNationTable(table);
        assertQuery(
                "SELECT " +
                        "content, " +
                        "file_format, " +
                        "record_count, " +
                        "CAST(column_sizes AS JSON), " +
                        "CAST(value_counts AS JSON), " +
                        "CAST(null_value_counts AS JSON), " +
                        "CAST(nan_value_counts AS JSON), " +
                        "CAST(lower_bounds AS JSON), " +
                        "CAST(upper_bounds AS JSON), " +
                        "key_metadata, " +
                        "split_offsets, " +
                        "equality_ids, " +
                        "file_sequence_number, " +
                        "data_sequence_number, " +
                        "referenced_data_file, " +
                        "first_row_id, " +
                        "content_offset, " +
                        "content_size_in_bytes " +
                        "FROM \"" + tableName + "$files\"",
                """
                       VALUES
                               (0,
                                'PARQUET',
                                25L,
                                JSON '{"1":137,"2":190,"3":91,"4":773}',
                                JSON '{"1":25,"2":25,"3":25,"4":25}',
                                jSON '{"1":0,"2":0,"3":0,"4":0}',
                                jSON '{}',
                                JSON '{"1":0,"2":"ALGERIA","3":0,"4":" haggle. careful"}',
                                JSON '{"1":24,"2":"VIETNAM","3":4,"4":"y final packaget"}',
                                null,
                                ARRAY[4L],
                                null,
                                1L,
                                1L,
                                null,
                                null,
                                null,
                                null),
                               (0,
                                'ORC',
                                10L,
                                JSON '{"1":2,"2":3}',
                                JSON '{"1":5,"2":3,"3":2}',
                                JSON '{"1":0,"2":2}',
                                JSON '{"4":1}',
                                JSON '{"1":0,"2":null,"3":null,"4":null}',
                                JSON '{"1":4,"2":null,"3":null,"4":null}',
                                X'54 72 69 6e 6f',
                                ARRAY[4L],
                                null,
                                2L,
                                2L,
                                null,
                                null,
                                null,
                                null),
                                (2,
                                'PARQUET',
                                1L,
                                JSON '{"3":52}',
                                JSON '{"3":1}',
                                JSON '{"3":0}',
                                JSON '{}',
                                JSON '{"1":null,"2":null,"3":1,"4":null}',
                                JSON '{"1":null,"2":null,"3":1,"4":null}',
                                null,
                                ARRAY[4],
                                ARRAY[3],
                                3L,
                                3L,
                                null,
                                null,
                                null,
                                null)
                """);
        // Verify columns with unpredictable exact values
        assertThat(query("SELECT bool_and(manifest_location IS NOT NULL), bool_and(pos IS NOT NULL) FROM \"" + tableName + "$files\""))
                .matches("VALUES (true, true)");
    }

    @Test
    public void testStatsFilePruning()
    {
        try (TestTable testTable = newTrinoTable("test_stats_file_pruning_", "(a INT, b INT) WITH (partitioning = ARRAY['b'])")) {
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (1, 10), (10, 10)", 2);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (200, 10), (300, 20)", 2);

            OptionalLong snapshotId = OptionalLong.of((long) computeScalar("SELECT snapshot_id FROM \"" + testTable.getName() + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES"));
            Table table = loadTable(testTable.getName());
            TableStatistics withNoFilter = TableStatisticsReader.makeTableStatistics(
                    TESTING_TYPE_MANAGER,
                    table,
                    snapshotId,
                    TupleDomain.all(),
                    TupleDomain.all(),
                    ImmutableSet.of(),
                    newDirectExecutorService(),
                    DataSize.ofBytes(Long.MAX_VALUE));
            assertThat(withNoFilter.getRowCount().getValue()).isEqualTo(4.0);

            TableStatistics withPartitionFilter = TableStatisticsReader.makeTableStatistics(
                    TESTING_TYPE_MANAGER,
                    table,
                    snapshotId,
                    TupleDomain.withColumnDomains(ImmutableMap.of(
                            IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(2, "b")).columnType(INTEGER).build(), Domain.singleValue(INTEGER, 10L))),
                    TupleDomain.all(),
                    ImmutableSet.of(),
                    newDirectExecutorService(),
                    DataSize.ofBytes(Long.MAX_VALUE));
            assertThat(withPartitionFilter.getRowCount().getValue()).isEqualTo(3.0);

            IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a")).columnType(INTEGER).build();
            TableStatistics withUnenforcedFilter = TableStatisticsReader.makeTableStatistics(
                    TESTING_TYPE_MANAGER,
                    table,
                    snapshotId,
                    TupleDomain.all(),
                    TupleDomain.withColumnDomains(ImmutableMap.of(
                            column, Domain.create(ValueSet.ofRanges(Range.greaterThan(INTEGER, 100L)), true))),
                    ImmutableSet.of(column),
                    newDirectExecutorService(),
                    DataSize.ofBytes(Long.MAX_VALUE));
            assertThat(withUnenforcedFilter.getRowCount().getValue()).isEqualTo(2.0);
        }
    }

    @Test
    public void testColumnStatsPruning()
    {
        try (TestTable testTable = newTrinoTable("test_column_stats_pruning_", "(a INT, b INT) WITH (partitioning = ARRAY['b'])")) {
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (1, 10), (10, 10)", 2);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (200, 10), (300, 20)", 2);

            OptionalLong snapshotId = OptionalLong.of((long) computeScalar("SELECT snapshot_id FROM \"" + testTable.getName() + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES"));
            Table table = loadTable(testTable.getName());
            TableStatistics withNoProjectedColumns = TableStatisticsReader.makeTableStatistics(
                    TESTING_TYPE_MANAGER,
                    table,
                    snapshotId,
                    TupleDomain.all(),
                    TupleDomain.all(),
                    ImmutableSet.of(),
                    newDirectExecutorService(),
                    DataSize.ofBytes(Long.MAX_VALUE));
            assertThat(withNoProjectedColumns.getRowCount().getValue()).isEqualTo(4.0);
            assertThat(withNoProjectedColumns.getColumnStatistics()).isEmpty();

            IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a")).columnType(INTEGER).build();
            TableStatistics withProjectedColumns = TableStatisticsReader.makeTableStatistics(
                    TESTING_TYPE_MANAGER,
                    table,
                    snapshotId,
                    TupleDomain.all(),
                    TupleDomain.all(),
                    ImmutableSet.of(column),
                    newDirectExecutorService(),
                    DataSize.ofBytes(Long.MAX_VALUE));
            assertThat(withProjectedColumns.getRowCount().getValue()).isEqualTo(4.0);
            assertThat(withProjectedColumns.getColumnStatistics()).containsOnlyKeys(column);
            assertThat(withProjectedColumns.getColumnStatistics().get(column))
                    .isEqualTo(ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(4.0))
                            .setRange(new DoubleRange(1.0, 300.0))
                            .build());

            TableStatistics withPartitionFilterAndProjectedColumn = TableStatisticsReader.makeTableStatistics(
                    TESTING_TYPE_MANAGER,
                    table,
                    snapshotId,
                    TupleDomain.all(),
                    TupleDomain.withColumnDomains(ImmutableMap.of(
                            IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(2, "b")).columnType(INTEGER).build(), Domain.singleValue(INTEGER, 10L))),
                    ImmutableSet.of(column),
                    newDirectExecutorService(),
                    DataSize.ofBytes(Long.MAX_VALUE));
            assertThat(withPartitionFilterAndProjectedColumn.getRowCount().getValue()).isEqualTo(3.0);
            assertThat(withPartitionFilterAndProjectedColumn.getColumnStatistics()).containsOnlyKeys(column);
            assertThat(withPartitionFilterAndProjectedColumn.getColumnStatistics().get(column))
                    .isEqualTo(ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(4.0))
                            .setRange(new DoubleRange(1.0, 200.0))
                            .build());
        }
    }

    @Test
    public void testStatsWithZeroRecordDataFiles()
    {
        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a")).columnType(INTEGER).build();
        try (TestTable testTable = newTrinoTable("test_stats_zero_record_data_files_", "(a INT)")) {
            BaseTable table = loadTable(testTable.getName());
            table.newAppend()
                    .appendFile(DataFiles.builder(table.spec())
                            .withFormat(ORC)
                            .withPath(table.location() + "/data/zero_records.orc")
                            .withFileSizeInBytes(1)
                            .withMetrics(new Metrics(0L, null, null, ImmutableMap.of(1, 0L), null))
                            .build())
                    .commit();

            TableStatistics statistics = tableStatistics(testTable.getName(), ImmutableSet.of(column));
            assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(0));
            assertThat(statistics.getColumnStatistics()).isEmpty();
        }
    }

    @Test
    public void testStatsMaxTotalManifestSize()
    {
        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a")).columnType(INTEGER).build();
        IcebergColumnHandle partitionColumn = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(2, "b")).columnType(INTEGER).build();
        try (TestTable testTable = newTrinoTable("test_stats_max_total_manifest_size_", "(a INT, b INT) WITH (partitioning = ARRAY['b'])")) {
            // The first manifest holds only b = 10, the second one both b = 10 and b = 20
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (1, 10), (10, 10)", 2);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (200, 10), (300, 20)", 2);
            // The limit counts only data manifests
            long totalManifestSize = (long) computeScalar("SELECT sum(length) FROM \"" + testTable.getName() + "$manifests\" WHERE content = 0");

            // At the limit, all manifests are read
            TableStatistics atLimit = tableStatistics(testTable.getName(), ImmutableSet.of(column), DataSize.ofBytes(totalManifestSize));
            assertThat(atLimit.getRowCount().getValue()).isEqualTo(4.0);
            assertThat(atLimit.getColumnStatistics().get(column))
                    .isEqualTo(ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(4.0))
                            .setRange(new DoubleRange(1.0, 300.0))
                            .build());

            // Above the limit, one manifest is read and the row count of the other comes from the manifest list
            TableStatistics aboveLimit = tableStatistics(testTable.getName(), ImmutableSet.of(column), DataSize.ofBytes(1));
            assertThat(aboveLimit.getRowCount().getValue()).isEqualTo(4.0);
            assertThat(aboveLimit.getColumnStatistics()).containsOnlyKeys(column);
            assertThat(aboveLimit.getColumnStatistics().get(column))
                    .isIn(
                            ColumnStatistics.builder()
                                    .setNullsFraction(Estimate.zero())
                                    .setDistinctValuesCount(Estimate.of(4.0))
                                    .setRange(new DoubleRange(1.0, 10.0))
                                    .build(),
                            ColumnStatistics.builder()
                                    .setNullsFraction(Estimate.zero())
                                    .setDistinctValuesCount(Estimate.of(4.0))
                                    .setRange(new DoubleRange(200.0, 300.0))
                                    .build());

            // One manifest is read even without any budget
            TableStatistics withoutBudget = tableStatistics(testTable.getName(), ImmutableSet.of(column), DataSize.ofBytes(0));
            assertThat(withoutBudget.getRowCount().getValue()).isEqualTo(4.0);
            assertThat(withoutBudget.getColumnStatistics()).containsOnlyKeys(column);

            // Only the second manifest straddles b = 10, so it is the one read. The first one wholly matches.
            TableStatistics withPartitionFilter = tableStatistics(
                    testTable.getName(),
                    TupleDomain.withColumnDomains(ImmutableMap.of(partitionColumn, Domain.singleValue(INTEGER, 10L))),
                    ImmutableSet.of(column),
                    DataSize.ofBytes(1));
            assertThat(withPartitionFilter.getRowCount().getValue()).isEqualTo(3.0);
            assertThat(withPartitionFilter.getColumnStatistics().get(column))
                    .isEqualTo(ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(4.0))
                            .setRange(new DoubleRange(200.0, 200.0))
                            .build());

            // No manifest wholly matches b <> 10, as the first one is pruned
            TableStatistics withPartitionRangeFilter = tableStatistics(
                    testTable.getName(),
                    TupleDomain.withColumnDomains(ImmutableMap.of(partitionColumn, Domain.create(ValueSet.ofRanges(Range.lessThan(INTEGER, 10L), Range.greaterThan(INTEGER, 10L)), false))),
                    ImmutableSet.of(column),
                    DataSize.ofBytes(1));
            assertThat(withPartitionRangeFilter.getRowCount().getValue()).isEqualTo(1.0);
            assertThat(withPartitionRangeFilter.getColumnStatistics().get(column).getRange()).contains(new DoubleRange(300.0, 300.0));

            // A $path filter makes every manifest straddle. Both are read, as the limit is exceeded only by the last one.
            String path = (String) computeScalar("SELECT file_path FROM \"" + testTable.getName() + "$files\" WHERE partition.b = 20");
            TableStatistics withPathFilter = tableStatistics(
                    testTable.getName(),
                    TupleDomain.withColumnDomains(ImmutableMap.of(pathColumnHandle(), Domain.singleValue(VARCHAR, utf8Slice(path)))),
                    ImmutableSet.of(column),
                    DataSize.ofBytes(totalManifestSize - 1));
            assertThat(withPathFilter.getRowCount().getValue()).isEqualTo(1.0);
            assertThat(withPathFilter.getColumnStatistics().get(column))
                    .isEqualTo(ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(4.0))
                            .setRange(new DoubleRange(300.0, 300.0))
                            .build());
        }
    }

    @Test
    public void testStatsMaxTotalManifestSizeExtrapolation()
    {
        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a")).columnType(VARCHAR).build();
        IcebergColumnHandle partitionColumn = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(2, "b")).columnType(INTEGER).build();
        try (TestTable testTable = newTrinoTable("test_stats_max_total_manifest_size_extrapolation_", "(a VARCHAR, b INT) WITH (partitioning = ARRAY['b'])")) {
            // Identical manifests, so that the estimates do not depend on which one is sampled
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES ('one', 10), (NULL, 10), ('three', 20)", 3);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES ('one', 10), (NULL, 10), ('three', 20)", 3);

            TableStatistics full = tableStatistics(testTable.getName(), ImmutableSet.of(column), DataSize.ofBytes(Long.MAX_VALUE));
            TableStatistics sampled = tableStatistics(testTable.getName(), ImmutableSet.of(column), DataSize.ofBytes(1));
            assertThat(sampled.getRowCount().getValue()).isEqualTo(6.0);
            assertThat(sampled.getColumnStatistics().get(column).getNullsFraction()).isEqualTo(Estimate.of(1.0 / 3));
            // The data size of the sampled manifest is scaled up to the whole table
            assertThat(sampled.getColumnStatistics().get(column).getDataSize().getValue())
                    .isCloseTo(full.getColumnStatistics().get(column).getDataSize().getValue(), offset(2.0));

            // Both manifests straddle b = 10. One is read, and its matching row ratio is applied to the other.
            TableStatistics withPartitionFilter = tableStatistics(
                    testTable.getName(),
                    TupleDomain.withColumnDomains(ImmutableMap.of(partitionColumn, Domain.singleValue(INTEGER, 10L))),
                    ImmutableSet.of(column),
                    DataSize.ofBytes(1));
            assertThat(withPartitionFilter.getRowCount().getValue()).isEqualTo(4.0);
            assertThat(withPartitionFilter.getColumnStatistics().get(column).getNullsFraction()).isEqualTo(Estimate.of(0.5));
        }
    }

    @Test
    public void testStatsManifestDecoding()
    {
        int threshold = TableStatisticsReader.INLINE_MANIFEST_DECODE_THRESHOLD;
        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a")).columnType(INTEGER).build();
        try (TestTable testTable = newTrinoTable("test_stats_manifest_decoding_", "(a INT)")) {
            for (int i = 0; i < threshold - 1; i++) {
                assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (" + i + ")", 1);
            }
            // manifests are decoded inline and accumulated into a single set of statistics
            assertThat(manifestCount(testTable.getName())).isLessThan(threshold);
            assertThat(tableRowCountFromStatistics(testTable.getName())).isEqualTo(threshold - 1);
            assertThat(columnRangeFromStatistics(testTable.getName(), column)).contains(new DoubleRange(0, threshold - 2));

            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (100)", 1);
            // manifests are decoded in parallel and the per-manifest statistics merged
            assertThat(manifestCount(testTable.getName())).isGreaterThanOrEqualTo(threshold);
            assertThat(tableRowCountFromStatistics(testTable.getName())).isEqualTo(threshold);
            assertThat(columnRangeFromStatistics(testTable.getName(), column)).contains(new DoubleRange(0, 100));
        }
    }

    private long manifestCount(String tableName)
    {
        return (long) computeScalar("SELECT count(*) FROM \"" + tableName + "$manifests\"");
    }

    private double tableRowCountFromStatistics(String tableName)
    {
        return tableStatistics(tableName, ImmutableSet.of()).getRowCount().getValue();
    }

    private Optional<DoubleRange> columnRangeFromStatistics(String tableName, IcebergColumnHandle column)
    {
        return tableStatistics(tableName, ImmutableSet.of(column))
                .getColumnStatistics()
                .get(column)
                .getRange();
    }

    @Test
    public void testStatsMaxTotalManifestSizeNoMatchInSample()
    {
        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a")).columnType(INTEGER).build();
        IcebergColumnHandle partitionColumn = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(2, "b")).columnType(INTEGER).build();
        try (TestTable testTable = newTrinoTable("test_stats_max_total_manifest_size_no_match_", "(a INT, b INT) WITH (partitioning = ARRAY['b'])")) {
            // Two manifests straddle b = 20 without matching it, and one wholly matches
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (1, 10), (2, 30)", 2);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (3, 10), (4, 30)", 2);
            assertUpdate("INSERT INTO " + testTable.getName() + " VALUES (5, 20), (6, 20)", 2);

            // One straddling manifest is read. The row count of the wholly matching one comes from the manifest list.
            TableStatistics statistics = tableStatistics(
                    testTable.getName(),
                    TupleDomain.withColumnDomains(ImmutableMap.of(partitionColumn, Domain.singleValue(INTEGER, 20L))),
                    ImmutableSet.of(column),
                    DataSize.ofBytes(1));
            assertThat(statistics.getRowCount().getValue()).isEqualTo(2.0);
        }
    }

    @Test
    public void testStatsMaxTotalManifestSizeFixedType()
    {
        String table = "test_stats_max_total_manifest_size_fixed_type_" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);
        Schema schema = new Schema(
                Types.NestedField.optional(1, "fixed_value", Types.FixedType.ofLength(4)),
                Types.NestedField.optional(2, "b", Types.IntegerType.get()));
        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "fixed_value")).columnType(VARBINARY).build();

        // Trino cannot create a fixed column
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        schema,
                        PartitionSpec.builderFor(schema).identity("b").build(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of())
                .commitTransaction();

        // Identical manifests, so that the estimates do not depend on which one is sampled
        assertUpdate("INSERT INTO " + table + " VALUES (X'00000001', 10), (NULL, 10), (NULL, 10)", 3);
        assertUpdate("INSERT INTO " + table + " VALUES (X'00000001', 10), (NULL, 10), (NULL, 10)", 3);

        // The values of the sampled manifest that are not null are scaled up to the whole table
        TableStatistics sampled = tableStatistics(table, ImmutableSet.of(column), DataSize.ofBytes(1));
        assertThat(sampled.getRowCount().getValue()).isEqualTo(6.0);
        assertThat(sampled.getColumnStatistics().get(column).getDataSize()).isEqualTo(Estimate.of(8));

        catalog.dropTable(SESSION, schemaTableName);
    }

    private TableStatistics tableStatistics(String tableName, Set<IcebergColumnHandle> projectedColumns)
    {
        return tableStatistics(tableName, projectedColumns, DataSize.ofBytes(Long.MAX_VALUE));
    }

    private TableStatistics tableStatistics(String tableName, Set<IcebergColumnHandle> projectedColumns, DataSize maxTotalManifestSize)
    {
        return tableStatistics(tableName, TupleDomain.all(), projectedColumns, maxTotalManifestSize);
    }

    private TableStatistics tableStatistics(String tableName, TupleDomain<IcebergColumnHandle> enforcedConstraint, Set<IcebergColumnHandle> projectedColumns, DataSize maxTotalManifestSize)
    {
        OptionalLong snapshotId = OptionalLong.of((long) computeScalar("SELECT snapshot_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES"));
        return TableStatisticsReader.makeTableStatistics(
                TESTING_TYPE_MANAGER,
                loadTable(tableName),
                snapshotId,
                enforcedConstraint,
                TupleDomain.all(),
                projectedColumns,
                newDirectExecutorService(),
                maxTotalManifestSize);
    }

    @Test
    public void testInt96TimestampWithTimeZone()
    {
        assertUpdate("CREATE TABLE hive.tpch.test_timestamptz_base (t timestamp) WITH (format = 'PARQUET')");
        assertUpdate("INSERT INTO hive.tpch.test_timestamptz_base (t) VALUES (timestamp '2022-07-26 12:13')", 1);

        // Writing TIMESTAMP WITH LOCAL TIME ZONE is not supported, so we first create Parquet object by writing unzoned
        // timestamp (which is converted to UTC using default timezone) and then creating another table that reads from the same file.
        String tableLocation = metastore.getTable("tpch", "test_timestamptz_base").orElseThrow().getStorage().getLocation();

        // TIMESTAMP WITH LOCAL TIME ZONE is not mapped to any Trino type, so we need to create the metastore entry manually
        metastore.createTable(
                new io.trino.metastore.Table(
                        "tpch",
                        "test_timestamptz",
                        Optional.of("hive"),
                        "EXTERNAL_TABLE",
                        new Storage(
                                HiveStorageFormat.PARQUET.toStorageFormat(),
                                Optional.of(tableLocation),
                                Optional.empty(),
                                false,
                                ImmutableMap.of()),
                        List.of(new Column("t", HiveType.HIVE_TIMESTAMPLOCALTZ, Optional.empty(), Map.of())),
                        List.of(),
                        ImmutableMap.of(),
                        Optional.empty(),
                        Optional.empty(),
                        OptionalLong.empty()),
                PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

        assertThat(query("SELECT * FROM hive.tpch.test_timestamptz"))
                .matches("VALUES TIMESTAMP '2022-07-26 17:13:00.000 UTC'");

        String path = (String) computeScalar("SELECT \"$path\" FROM hive.tpch.test_timestamptz_base");
        long size = (long) computeScalar("SELECT \"$file_size\" FROM hive.tpch.test_timestamptz_base");

        // Read a Parquet file from Iceberg connector
        assertUpdate("CREATE TABLE iceberg.tpch.test_timestamptz_migrated(t TIMESTAMP(6) WITH TIME ZONE)");

        BaseTable table = loadTable("test_timestamptz_migrated");

        table.updateProperties()
                .set(DEFAULT_NAME_MAPPING, toJson(MappingUtil.create(table.schema())))
                .commit();

        table.newAppend()
                .appendFile(DataFiles.builder(table.spec())
                        .withPath(path)
                        .withFormat(PARQUET)
                        .withFileSizeInBytes(size)
                        .withRecordCount(1)
                        .build())
                .commit();

        assertThat(query("SELECT * FROM iceberg.tpch.test_timestamptz_migrated"))
                .matches("VALUES TIMESTAMP '2022-07-26 17:13:00.000000 UTC'");

        assertUpdate("DROP TABLE hive.tpch.test_timestamptz_base");
        assertUpdate("DROP TABLE hive.tpch.test_timestamptz");
        assertUpdate("DROP TABLE iceberg.tpch.test_timestamptz_migrated");
    }

    @Test
    public void testSnapshotReferenceSystemTable()
    {
        try (TestTable table = newTrinoTable("test_snapshot_reference_system_table_cleanup_", "WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = this.loadTable(tableName);
            long snapshotId1 = icebergTable.currentSnapshot().snapshotId();
            icebergTable.manageSnapshots()
                    .createTag("test-tag", snapshotId1)
                    .setMaxRefAgeMs("test-tag", 1)
                    .commit();

            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation LIMIT 5", 5);
            icebergTable.refresh();
            long snapshotId2 = icebergTable.currentSnapshot().snapshotId();
            icebergTable.manageSnapshots()
                    .createBranch("test-branch", snapshotId2)
                    .setMaxSnapshotAgeMs("test-branch", 1)
                    .commit();

            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation LIMIT 5", 5);
            icebergTable.refresh();
            long snapshotId3 = icebergTable.currentSnapshot().snapshotId();
            icebergTable.manageSnapshots()
                    .createBranch("test-branch2", snapshotId3)
                    .setMinSnapshotsToKeep("test-branch2", 1)
                    .commit();

            assertQuery("SHOW COLUMNS FROM \"" + tableName + "$refs\"",
                    "VALUES ('name', 'varchar', '', '')," +
                            "('type', 'varchar', '', '')," +
                            "('snapshot_id', 'bigint', '', '')," +
                            "('max_reference_age_in_ms', 'bigint', '', '')," +
                            "('min_snapshots_to_keep', 'integer', '', '')," +
                            "('max_snapshot_age_in_ms', 'bigint', '', '')");

            assertQuery("SELECT * FROM \"" + tableName + "$refs\"",
                    "VALUES ('test-tag', 'TAG', " + snapshotId1 + ", 1, null, null)," +
                            "('test-branch', 'BRANCH', " + snapshotId2 + ", null, null, 1)," +
                            "('test-branch2', 'BRANCH', " + snapshotId3 + ", null, 1, null)," +
                            "('main', 'BRANCH', " + snapshotId3 + ", null, null, null)");
        }
    }

    @Test
    public void testReadingSnapshotReference()
    {
        try (TestTable table = newTrinoTable("test_reading_snapshot_reference_cleanup_", "WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = table.getName();
            Table icebergTable = loadTable(tableName);
            long refSnapshotId = icebergTable.currentSnapshot().snapshotId();
            icebergTable.manageSnapshots()
                    .createTag("test-tag", refSnapshotId)
                    .createBranch("test-branch", refSnapshotId)
                    .commit();
            assertQuery("SELECT * FROM \"" + tableName + "$refs\"",
                    "VALUES ('test-tag', 'TAG', " + refSnapshotId + ", null, null, null)," +
                            "('test-branch', 'BRANCH', " + refSnapshotId + ", null, null, null)," +
                            "('main', 'BRANCH', " + refSnapshotId + ", null, null, null)");

            assertUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation LIMIT 5", 5);
            assertQuery("SELECT * FROM " + tableName + " FOR VERSION AS OF " + refSnapshotId,
                    "SELECT * FROM nation");
            assertQuery("SELECT * FROM " + tableName + " FOR VERSION AS OF 'test-tag'",
                    "SELECT * FROM nation");
            assertQuery("SELECT * FROM " + tableName + " FOR VERSION AS OF 'test-branch'",
                    "SELECT * FROM nation");

            assertQueryFails("SELECT * FROM " + tableName + " FOR VERSION AS OF 'test-wrong-ref'",
                    ".*?Cannot find snapshot with reference name: test-wrong-ref");
            assertQueryFails("SELECT * FROM " + tableName + " FOR VERSION AS OF 'TEST-TAG'",
                    ".*?Cannot find snapshot with reference name: TEST-TAG");
        }
    }

    @Test
    public void testNestedFieldPartitioning()
    {
        try (TestTable table = newTrinoTable("test_nested_field_partitioning_cleanup_", "(id INT, district ROW(name VARCHAR), state ROW(name VARCHAR)) WITH (partitioning = ARRAY['\"state.name\"'])")) {
            String tableName = table.getName();
            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(1, ROW('Patna'), ROW('BH')), " +
                            "(2, ROW('Patna'), ROW('BH')), " +
                            "(3, ROW('Bengaluru'), ROW('KA')), " +
                            "(4, ROW('Bengaluru'), ROW('KA'))",
                    4);
            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(5, ROW('Patna'), ROW('BH')), " +
                            "(6, ROW('Patna'), ROW('BH')), " +
                            "(7, ROW('Bengaluru'), ROW('KA')), " +
                            "(8, ROW('Bengaluru'), ROW('KA'))",
                    4);
            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(4);

            assertUpdate("DELETE FROM " + tableName + " WHERE district.name = 'Bengaluru'", 4);
            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(4);

            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['\"state.name\"', '\"district.name\"']");
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.spec().fields().stream().map(PartitionField::name).toList())
                    .containsExactlyInAnyOrder("state.name", "district.name");

            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(9, ROW('Patna'), ROW('BH')), " +
                            "(10, ROW('Bengaluru'), ROW('BH')), " +
                            "(11, ROW('Bengaluru'), ROW('KA')), " +
                            "(12, ROW('Bengaluru'), ROW('KA'))",
                    4);
            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(7);

            assertQuery("SELECT id, district.name, state.name FROM " + tableName, "VALUES " +
                    "(1, 'Patna', 'BH'), " +
                    "(2, 'Patna', 'BH'), " +
                    "(5, 'Patna', 'BH'), " +
                    "(6, 'Patna', 'BH'), " +
                    "(9, 'Patna', 'BH'), " +
                    "(10, 'Bengaluru', 'BH'), " +
                    "(11, 'Bengaluru', 'KA'), " +
                    "(12, 'Bengaluru', 'KA')");

            assertUpdate("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(3);
        }
    }

    @Test
    public void testHighlyNestedFieldPartitioning()
    {
        try (TestTable table = newTrinoTable("test_highly_nested_field_partitioning_cleanup_",
                "(id INT, country ROW(name VARCHAR, state ROW(name VARCHAR, district ROW(name VARCHAR))))" +
                        " WITH (partitioning = ARRAY['\"country.state.district.name\"'])")) {
            String tableName = table.getName();

            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(1, ROW('India', ROW('BH', ROW('Patna')))), " +
                            "(2, ROW('India', ROW('BH', ROW('Patna')))), " +
                            "(3, ROW('India', ROW('KA', ROW('Bengaluru')))), " +
                            "(4, ROW('India', ROW('KA', ROW('Bengaluru'))))",
                    4);
            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(5, ROW('India', ROW('BH', ROW('Patna')))), " +
                            "(6, ROW('India', ROW('BH', ROW('Patna')))), " +
                            "(7, ROW('India', ROW('KA', ROW('Bengaluru')))), " +
                            "(8, ROW('India', ROW('KA', ROW('Bengaluru'))))",
                    4);
            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(4);

            assertQuery("SELECT partition.\"country.state.district.name\" FROM \"" + tableName + "$partitions\"", "VALUES 'Patna', 'Bengaluru'");

            assertUpdate("DELETE FROM " + tableName + " WHERE country.state.district.name = 'Bengaluru'", 4);
            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(2);

            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['\"country.state.district.name\"', '\"country.state.name\"']");
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.spec().fields().stream().map(PartitionField::name).toList())
                    .containsExactlyInAnyOrder("country.state.district.name", "country.state.name");

            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(9, ROW('India', ROW('BH', ROW('Patna')))), " +
                            "(10, ROW('India', ROW('BH', ROW('Bengaluru')))), " +
                            "(11, ROW('India', ROW('KA', ROW('Bengaluru')))), " +
                            "(12, ROW('India', ROW('KA', ROW('Bengaluru'))))",
                    4);

            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(5);

            assertQuery("SELECT id, country.name, country.state.name, country.state.district.name FROM " + tableName, "VALUES " +
                    "(1, 'India', 'BH', 'Patna'), " +
                    "(2, 'India', 'BH', 'Patna'), " +
                    "(5, 'India', 'BH', 'Patna'), " +
                    "(6, 'India', 'BH', 'Patna'), " +
                    "(9, 'India', 'BH', 'Patna'), " +
                    "(10, 'India', 'BH', 'Bengaluru'), " +
                    "(11, 'India', 'KA', 'Bengaluru'), " +
                    "(12, 'India', 'KA', 'Bengaluru')");

            assertUpdate("ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(3);
        }
    }

    @Test
    public void testHighlyNestedFieldPartitioningWithTruncateTransform()
    {
        try (TestTable table = newTrinoTable("test_highly_nested_field_partitioning_with_transform_cleanup_",
                "(id INT, country ROW(name VARCHAR, state ROW(name VARCHAR, district ROW(name VARCHAR))))" +
                        " WITH (partitioning = ARRAY['truncate(\"country.state.district.name\", 5)'])")) {
            String tableName = table.getName();

            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(1, ROW('India', ROW('BH', ROW('Patna')))), " +
                            "(2, ROW('India', ROW('BH', ROW('Patna_Truncate')))), " +
                            "(3, ROW('India', ROW('DL', ROW('Delhi')))), " +
                            "(4, ROW('India', ROW('DL', ROW('Delhi_Truncate'))))",
                    4);

            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(2);
            List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
            List<MaterializedRow> partitionedFiles = files.stream()
                    .filter(file -> ((String) file.getField(0)).contains("country.state.district.name_trunc="))
                    .collect(toImmutableList());

            assertThat(partitionedFiles).hasSize(2);
            assertThat(partitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(4L);

            assertQuery("SELECT id, country.state.district.name, country.state.name, country.name FROM " + tableName, "VALUES " +
                    "(1, 'Patna', 'BH', 'India'), " +
                    "(2, 'Patna_Truncate', 'BH', 'India'), " +
                    "(3, 'Delhi', 'DL', 'India'), " +
                    "(4, 'Delhi_Truncate', 'DL', 'India')");
        }
    }

    @Test
    public void testHighlyNestedFieldPartitioningWithBucketTransform()
    {
        try (TestTable table = newTrinoTable("test_highly_nested_field_partitioning_with_transform_cleanup_",
                "(id INT, country ROW(name VARCHAR, state ROW(name VARCHAR, district ROW(name VARCHAR))))" +
                        " WITH (partitioning = ARRAY['bucket(\"country.state.district.name\", 2)'])")) {
            String tableName = table.getName();

            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "(1, ROW('India', ROW('BH', ROW('Patna')))), " +
                            "(2, ROW('India', ROW('MH', ROW('Mumbai')))), " +
                            "(3, ROW('India', ROW('DL', ROW('Delhi')))), " +
                            "(4, ROW('India', ROW('KA', ROW('Bengaluru'))))",
                    4);

            assertThat(loadTable(tableName).newScan().planFiles()).hasSize(2);
            List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
            List<MaterializedRow> partitionedFiles = files.stream()
                    .filter(file -> ((String) file.getField(0)).contains("country.state.district.name_bucket="))
                    .collect(toImmutableList());

            assertThat(partitionedFiles).hasSize(2);
            assertThat(partitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(4L);

            assertQuery("SELECT id, country.state.district.name, country.state.name, country.name FROM " + tableName, "VALUES " +
                    "(1, 'Patna', 'BH', 'India'), " +
                    "(2, 'Mumbai', 'MH', 'India'), " +
                    "(3, 'Delhi', 'DL', 'India'), " +
                    "(4, 'Bengaluru', 'KA', 'India')");
        }
    }

    @Test
    public void testHighlyNestedFieldPartitioningWithTimestampTransform()
    {
        testHighlyNestedFieldPartitioningWithTimestampTransform(
                "ARRAY['year(\"grandparent.parent.ts\")']",
                ".*?(grandparent\\.parent\\.ts_year=.*/).*",
                ImmutableSet.of("grandparent.parent.ts_year=2021/", "grandparent.parent.ts_year=2022/", "grandparent.parent.ts_year=2023/"));
        testHighlyNestedFieldPartitioningWithTimestampTransform(
                "ARRAY['month(\"grandparent.parent.ts\")']",
                ".*?(grandparent\\.parent\\.ts_month=.*/).*",
                ImmutableSet.of("grandparent.parent.ts_month=2021-01/", "grandparent.parent.ts_month=2022-02/", "grandparent.parent.ts_month=2023-03/"));
        testHighlyNestedFieldPartitioningWithTimestampTransform(
                "ARRAY['day(\"grandparent.parent.ts\")']",
                ".*?(grandparent\\.parent\\.ts_day=.*/).*",
                ImmutableSet.of("grandparent.parent.ts_day=2021-01-01/", "grandparent.parent.ts_day=2022-02-02/", "grandparent.parent.ts_day=2023-03-03/"));
        testHighlyNestedFieldPartitioningWithTimestampTransform(
                "ARRAY['hour(\"grandparent.parent.ts\")']",
                ".*?(grandparent\\.parent\\.ts_hour=.*/).*",
                ImmutableSet.of("grandparent.parent.ts_hour=2021-01-01-01/", "grandparent.parent.ts_hour=2022-02-02-02/", "grandparent.parent.ts_hour=2023-03-03-03/"));
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/25077
    void testHighlyNestedFields()
    {
        String table = "test_highly_nested_fields" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);

        List<Types.NestedField> fields = IntStream.rangeClosed(1, 10000)
                .mapToObj(i -> Types.NestedField.optional(i, "field_" + i, Types.LongType.get()))
                .collect(toImmutableList());

        Types.NestedField column = Types.NestedField.optional(10001, "row_col", Types.StructType.of(fields));

        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        new Schema(column),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of())
                .commitTransaction();

        assertUpdate("INSERT INTO " + table + " VALUES NULL", 1);
        assertUpdate("UPDATE " + table + " SET row_col = NULL", 1);
        assertUpdate("MERGE INTO " + table + " USING (VALUES 42) t(dummy) ON false WHEN NOT MATCHED THEN INSERT VALUES (NULL)", 1);
        assertUpdate("ALTER TABLE " + table + " EXECUTE optimize");
        assertThat(query("SELECT * FROM " + table))
                .skippingTypesCheck()
                .matches("VALUES NULL, NULL");

        assertUpdate("DELETE FROM " + table, 2);
        assertQueryReturnsEmptyResult("SELECT * FROM " + table);

        assertUpdate("DROP TABLE " + table);
    }

    @Test
    void testMapValueSchemaChange()
    {
        testMapValueSchemaChange("PARQUET", "map(array[1, 2], array[NULL, NULL])");
        testMapValueSchemaChange("ORC", "map(array[1, 2], array[row(NULL), row(NULL)])");
        testMapValueSchemaChange("AVRO", "map(array[1, 2], array[row(NULL), row(NULL)])");
    }

    private void testMapValueSchemaChange(String format, String expectedValue)
    {
        try (TestTable table = newTrinoTable(
                "test_map_value_schema_change",
                "WITH (format = '" + format + "') AS SELECT CAST(map(array[1, 2], array[row(2), row(3)]) AS map(integer, row(field integer))) col")) {
            // An empty map in its own data file is read as a batch with no map entries
            assertUpdate("INSERT INTO " + table.getName() + " VALUES map()", 1);
            Table icebergTable = loadTable(table.getName());
            icebergTable.updateSchema()
                    .addColumn("col.value", "new_field", Types.IntegerType.get())
                    .deleteColumn("col.value.field")
                    .commit();
            assertThat(query("SELECT * FROM " + table.getName()))
                    .as("Format: %s", format)
                    .matches("VALUES CAST(" + expectedValue + " AS map(integer, row(new_field integer))), map()");
        }
    }

    @Test
    public void testUpdateAfterEqualityDelete()
            throws Exception
    {
        String tableName = "test_update_after_equality_delete_" + randomNameSuffix();
        for (String format : ImmutableList.of("PARQUET", "ORC", "AVRO")) {
            assertUpdate("CREATE TABLE " + tableName + " WITH (format = '" + format + "') AS SELECT * FROM tpch.tiny.nation", 25);
            Table icebergTable = loadTable(tableName);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            writeEqualityDeleteToNationTable(icebergTable);
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "1");
            assertUpdate("UPDATE " + tableName + " SET comment = 'test'", 20);
            assertQuery("SELECT nationkey, comment FROM " + tableName, "SELECT nationkey, 'test' FROM nation WHERE regionkey != 1");
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testMetadataDeleteAfterCommitEnabled()
            throws IOException
    {
        int metadataPreviousVersionCount = 5;
        try (TestTable table = newTrinoTable("test_metadata_delete_after_commit_enabled_", "(_bigint BIGINT, _varchar VARCHAR)")) {
            String tableName = table.getName();
            BaseTable icebergTable = loadTable(tableName);
            String location = icebergTable.location();
            icebergTable.updateProperties()
                    .set(METADATA_DELETE_AFTER_COMMIT_ENABLED, "true")
                    .set(METADATA_PREVIOUS_VERSIONS_MAX, String.valueOf(metadataPreviousVersionCount))
                    .commit();

            TrinoFileSystem trinoFileSystem = fileSystemFactory.create(SESSION);
            Map<String, Long> historyMetadataFiles = getMetadataFileAndUpdatedMillis(trinoFileSystem, location);
            for (int i = 0; i < 10; i++) {
                assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a')", 1);
                Map<String, Long> metadataFiles = getMetadataFileAndUpdatedMillis(trinoFileSystem, location);
                historyMetadataFiles.putAll(metadataFiles);
                assertThat(metadataFiles.size()).isLessThanOrEqualTo(1 + metadataPreviousVersionCount);
                Set<String> expectMetadataFiles = historyMetadataFiles
                        .entrySet()
                        .stream()
                        .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                        .limit(metadataPreviousVersionCount + 1)
                        .map(Map.Entry::getKey)
                        .collect(Collectors.toSet());
                assertThat(metadataFiles.keySet()).containsAll(expectMetadataFiles);
            }
        }
    }

    @Test
    void testAnalyzeNoSnapshot()
    {
        String table = "test_analyze_no_snapshot" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);

        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        new Schema(Types.NestedField.optional(1, "x", Types.LongType.get())),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of())
                .commitTransaction();

        String expectedStats =
                """
                VALUES
                ('x', 0e0, 0e0, 1e0, NULL, NULL, NULL),
                (NULL, NULL, NULL, NULL, 0e0, NULL, NULL)
                """;

        assertThat(query("SHOW STATS FOR " + table))
                .skippingTypesCheck()
                .matches(expectedStats);

        assertUpdate("ANALYZE " + table);

        assertThat(query("SHOW STATS FOR " + table))
                .skippingTypesCheck()
                .matches(expectedStats);

        catalog.dropTable(SESSION, schemaTableName);
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/20511
    void testRequiredField()
    {
        testRequiredField(true);
        testRequiredField(false);
    }

    @Test
    public void testParquetDictionaryDisabledColumn()
            throws IOException
    {
        String tableName = "test_dictionary_disabled_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (dictionary varchar, plain varchar) WITH (format = 'PARQUET')");
        loadTable(tableName).updateProperties()
                .set(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "plain", "FALSE")
                .commit();
        assertUpdate("INSERT INTO " + tableName + " SELECT CAST(x % 5 AS varchar), CAST(x % 5 AS varchar) FROM UNNEST(sequence(1, 1000)) AS t(x)", 1000);

        assertThat(columnsWithDictionary(tableName, 0)).containsExactly("dictionary");
        assertQuery("SELECT plain, count(*) FROM " + tableName + " GROUP BY plain", "VALUES ('0', 200), ('1', 200), ('2', 200), ('3', 200), ('4', 200)");
    }

    @Test
    public void testParquetDictionaryDisabledNestedColumn()
            throws IOException
    {
        String tableName = "test_dictionary_disabled_nested_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (dictionary varchar, \"a-b\" varchar, tags array(varchar), attributes map(varchar, integer)) WITH (format = 'PARQUET')");
        loadTable(tableName).updateProperties()
                .set(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "a-b", "false")
                .set(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "tags.element", "false")
                .set(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "attributes.key", "false")
                .set(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "attributes.value", "false")
                .commit();
        assertUpdate("INSERT INTO " + tableName + " SELECT CAST(x % 5 AS varchar), CAST(x % 5 AS varchar), ARRAY[CAST(x % 5 AS varchar)], MAP(ARRAY[CAST(x % 5 AS varchar)], ARRAY[x % 5]) FROM UNNEST(sequence(1, 1000)) AS t(x)", 1000);

        assertThat(columnsWithDictionary(tableName, 0)).containsExactly("dictionary");
    }

    @Test
    public void testParquetDictionarySettingSkipsPositionDeletes()
            throws IOException
    {
        String tableName = "test_dictionary_disabled_deletes_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (file_path varchar, v integer) WITH (format = 'PARQUET', format_version = 2)");
        loadTable(tableName).updateProperties()
                .set(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "file_path", "false")
                .commit();
        assertUpdate("INSERT INTO " + tableName + " SELECT 'a', x FROM UNNEST(sequence(1, 1000)) AS t(x)", 1000);
        assertUpdate("DELETE FROM " + tableName + " WHERE v % 2 = 0", 500);

        assertThat(columnsWithDictionary(tableName, 1)).contains("file_path");
    }

    private void testRequiredField(boolean projectionPushdown)
    {
        Session projectionPushdownEnabled = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "projection_pushdown_enabled", Boolean.toString(projectionPushdown))
                .build();

        String table = "test_required_field" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);

        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        new Schema(
                                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                                Types.NestedField.optional(2, "struct", Types.StructType.of(
                                        Types.NestedField.required(3, "field", Types.IntegerType.get())))),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of())
                .commitTransaction();

        assertUpdate("INSERT INTO " + table + " VALUES (1, row(10)), (2, NULL)", 2);

        assertThat(query(projectionPushdownEnabled, "SELECT id FROM " + table + " WHERE struct.field IS NOT NULL"))
                .matches("VALUES 1");
        assertThat(query(projectionPushdownEnabled, "SELECT id FROM " + table + " WHERE struct.field IS NULL"))
                .matches("VALUES 2");

        catalog.dropTable(SESSION, schemaTableName);
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/32496
    void testFixedType()
    {
        testFixedType("PARQUET", 8);
        testFixedType("ORC", 8);
        // Avro data files have no null counts, so all rows are counted
        testFixedType("AVRO", 12);
    }

    private void testFixedType(String fileFormat, double expectedDataSize)
    {
        String table = "test_fixed_type" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);

        // Trino cannot create a fixed column
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        new Schema(
                                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                                Types.NestedField.optional(2, "fixed_value", Types.FixedType.ofLength(4))),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of(TableProperties.DEFAULT_FILE_FORMAT, fileFormat))
                .commitTransaction();

        assertUpdate("INSERT INTO " + table + " VALUES (1, X'00000001'), (2, X'00000002'), (3, NULL)", 3);

        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value = X'00000002'"))
                .matches("VALUES 2");
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value = X'00000003'"))
                .returnsEmptyResult();
        assertThat(query("SELECT a.id FROM " + table + " a JOIN " + table + " b ON a.fixed_value = b.fixed_value"))
                .matches("VALUES 1, 2");
        assertFixedTypeFilterWithOtherLength(table);

        // the data size is the total size of the values that are not null
        assertThat(computeActual("SHOW STATS FOR " + table).getMaterializedRows())
                .filteredOn(row -> "fixed_value".equals(row.getField(0)))
                .extracting(row -> row.getField(1))
                .containsExactly(expectedDataSize);

        // a column added after the last write is only in the current schema, not in the schema of the snapshot
        loadTable(table).updateSchema()
                .addColumn("added", Types.FixedType.ofLength(2))
                .commit();
        assertThat(query("EXPLAIN SELECT id FROM " + table + " WHERE added > X'01'")).succeeds();
        assertThat(query("SELECT id FROM " + table + " WHERE added > X'01'"))
                .returnsEmptyResult();

        catalog.dropTable(SESSION, schemaTableName);
    }

    @Test
    void testFixedTypeIdentityPartitioning()
    {
        String table = "test_fixed_type_identity_partitioning" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);

        // Trino cannot create a fixed column
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "fixed_value", Types.FixedType.ofLength(4)));
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        schema,
                        PartitionSpec.builderFor(schema).identity("fixed_value").build(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of())
                .commitTransaction();

        assertUpdate("INSERT INTO " + table + " VALUES (1, X'00000001'), (2, X'00000002'), (3, NULL)", 3);

        assertThat(query("SELECT * FROM " + table))
                .matches("VALUES (1, X'00000001'), (2, X'00000002'), (3, NULL)");
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value = X'00000002'"))
                .matches("VALUES 2");
        assertFixedTypeFilterWithOtherLength(table);
        assertThat(query("SELECT id, \"$partition\".fixed_value FROM " + table))
                .matches("VALUES (1, X'00000001'), (2, X'00000002'), (3, NULL)");
        assertThat(query("SELECT partition.fixed_value FROM \"" + table + "$partitions\""))
                .matches("VALUES X'00000001', X'00000002', NULL");
        assertThat(query("SELECT partition.fixed_value FROM \"" + table + "$files\""))
                .matches("VALUES X'00000001', X'00000002', NULL");
        assertThat(query("SELECT data_file.partition.fixed_value FROM \"" + table + "$entries\""))
                .matches("VALUES X'00000001', X'00000002', NULL");
        assertThat(query("SELECT lower_bounds.\"2\", upper_bounds.\"2\" FROM \"" + table + "$files\""))
                .matches("VALUES (X'00000001', X'00000001'), (X'00000002', X'00000002'), (NULL, NULL)");
        assertThat(query("SHOW STATS FOR (SELECT * FROM " + table + " WHERE fixed_value > X'0000')"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        ('id', NULL, 2e0, 0e0, NULL, '1', '2'),
                        ('fixed_value', 8e0, 2e0, 0e0, NULL, NULL, NULL),
                        (NULL, NULL, NULL, NULL, 2e0, NULL, NULL)
                        """);
        Session metadataQueries = Session.builder(getSession())
                .setSystemProperty("optimize_metadata_queries", "true")
                .build();
        assertThat(query(metadataQueries, "SELECT DISTINCT fixed_value FROM " + table + " WHERE fixed_value > X'0000'"))
                .matches("VALUES X'00000001', X'00000002'");
        // the build side has more than 200 values, so the dynamic filter is a span with a high bound shorter than the column
        Session dynamicFilterSpans = Session.builder(getSession())
                .setSystemProperty("join_reordering_strategy", "NONE")
                .setSystemProperty("join_distribution_type", "BROADCAST")
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "dynamic_filtering_wait_timeout", "10s")
                .build();
        assertThat(query(dynamicFilterSpans, "SELECT a.id FROM " + table + " a JOIN (SELECT to_big_endian_32(CAST(x AS integer)) v FROM UNNEST(sequence(1, 300)) t(x) UNION ALL SELECT X'01') b ON a.fixed_value = b.v"))
                .matches("VALUES 1, 2");

        assertUpdate("DELETE FROM " + table + " WHERE fixed_value > X'0000000100'", 1);
        assertThat(query("SELECT id FROM " + table))
                .matches("VALUES 1, 3");

        catalog.dropTable(SESSION, schemaTableName);
    }

    @Test
    void testFixedTypeConcurrentUpdate()
    {
        String table = "test_fixed_type_concurrent_update" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "fixed_value", Types.FixedType.ofLength(4)));
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        schema,
                        PartitionSpec.builderFor(schema).identity("id").build(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of())
                .commitTransaction();
        assertUpdate("INSERT INTO " + table + " VALUES (1, X'00000001'), (2, X'00000002'), (3, X'00000003')", 3);

        int threads = 3;
        CyclicBarrier barrier = new CyclicBarrier(threads);
        ExecutorService executor = newFixedThreadPool(threads);
        try {
            // Iceberg binds the conflict detection filter when another commit lands first
            List<Future<MaterializedResult>> updates = IntStream.rangeClosed(1, threads)
                    .mapToObj(id -> executor.submit(() -> {
                        barrier.await(10, SECONDS);
                        return getQueryRunner().execute("UPDATE " + table + " SET fixed_value = X'000000FF' WHERE id = " + id + " AND fixed_value > X'0000'");
                    }))
                    .collect(toImmutableList());
            updates.forEach(MoreFutures::getFutureValue);
            assertThat(query("SELECT id, fixed_value FROM " + table))
                    .matches("VALUES (1, X'000000FF'), (2, X'000000FF'), (3, X'000000FF')");
        }
        finally {
            executor.shutdownNow();
            catalog.dropTable(SESSION, schemaTableName);
        }
    }

    @Test
    void testFixedTypeNestedField()
    {
        String table = "test_fixed_type_nested_field" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);

        // Trino cannot create a fixed column
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        new Schema(
                                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                                Types.NestedField.optional(2, "row_value", Types.StructType.of(
                                        Types.NestedField.optional(3, "fixed_value", Types.FixedType.ofLength(4))))),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of())
                .commitTransaction();

        assertUpdate("INSERT INTO " + table + " VALUES (1, ROW(X'00000001')), (2, ROW(X'00000002'))", 2);
        assertThat(query("SELECT id FROM " + table + " WHERE row_value.fixed_value IN (X'01', X'00000002')"))
                .matches("VALUES 2");
        assertThat(query("SELECT id FROM " + table + " WHERE row_value.fixed_value > X'00'"))
                .matches("VALUES 1, 2");

        catalog.dropTable(SESSION, schemaTableName);
    }

    private void assertFixedTypeFilterWithOtherLength(String table)
    {
        // Trino reads a fixed column as varbinary, so a filter can have a value with a different length than the column
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value = X'01'"))
                .returnsEmptyResult();
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value <> X'01'"))
                .matches("VALUES 1, 2");
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value IN (X'01', X'00000002')"))
                .matches("VALUES 2");
        // a shorter value is before each value that starts with it
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value > X'0000'"))
                .matches("VALUES 1, 2");
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value <= X'000000'"))
                .returnsEmptyResult();
        // a longer value is after the value that it starts with
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value < X'0000000100'"))
                .matches("VALUES 1");
        assertThat(query("SELECT id FROM " + table + " WHERE fixed_value >= X'0000000100'"))
                .matches("VALUES 2");
    }

    @Test
    void testFixedTypeWriteOtherLength()
    {
        testFixedTypeWriteOtherLength("PARQUET");
        testFixedTypeWriteOtherLength("ORC");
        testFixedTypeWriteOtherLength("AVRO");
    }

    private void testFixedTypeWriteOtherLength(String fileFormat)
    {
        String table = "test_fixed_type_write_other_length" + randomNameSuffix();
        SchemaTableName schemaTableName = new SchemaTableName("tpch", table);

        // Trino cannot create a fixed column
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        new Schema(
                                Types.NestedField.optional(1, "fixed_value", Types.FixedType.ofLength(4)),
                                Types.NestedField.optional(2, "row_value", Types.StructType.of(
                                        Types.NestedField.optional(3, "fixed_value", Types.FixedType.ofLength(4)))),
                                Types.NestedField.optional(4, "array_value", Types.ListType.ofOptional(5, Types.FixedType.ofLength(4))),
                                Types.NestedField.optional(6, "map_value", Types.MapType.ofOptional(7, 8, Types.FixedType.ofLength(4), Types.FixedType.ofLength(4)))),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of(TableProperties.DEFAULT_FILE_FORMAT, fileFormat))
                .commitTransaction();

        String validRow = "X'00000001', CAST(ROW(X'00000001') AS ROW(fixed_value VARBINARY)), ARRAY[X'00000001', NULL], MAP(ARRAY[X'00000001'], ARRAY[X'00000001'])";
        assertUpdate("INSERT INTO " + table + " VALUES (" + validRow + "), (NULL, NULL, NULL, NULL)", 2);

        assertThat(query("INSERT INTO " + table + " (fixed_value) VALUES X'01'"))
                .failure()
                .hasErrorCode(CONSTRAINT_VIOLATION)
                .hasMessage("Value of length 1 not allowed for fixed[4] column: fixed_value");
        assertThat(query("INSERT INTO " + table + " (fixed_value) VALUES X'0000000001'"))
                .failure()
                .hasErrorCode(CONSTRAINT_VIOLATION)
                .hasMessage("Value of length 5 not allowed for fixed[4] column: fixed_value");
        assertThat(query("UPDATE " + table + " SET fixed_value = X'01' WHERE fixed_value IS NOT NULL"))
                .failure()
                .hasErrorCode(CONSTRAINT_VIOLATION)
                .hasMessage("Value of length 1 not allowed for fixed[4] column: fixed_value");
        assertThat(query("INSERT INTO " + table + " (row_value) SELECT CAST(ROW(X'01') AS ROW(fixed_value VARBINARY))"))
                .failure()
                .hasErrorCode(CONSTRAINT_VIOLATION)
                .hasMessage("Value of length 1 not allowed for fixed[4] column: row_value.fixed_value");
        assertThat(query("INSERT INTO " + table + " (array_value) VALUES ARRAY[X'00000001', X'01']"))
                .failure()
                .hasErrorCode(CONSTRAINT_VIOLATION)
                .hasMessage("Value of length 1 not allowed for fixed[4] column: array_value.element");
        assertThat(query("INSERT INTO " + table + " (map_value) VALUES MAP(ARRAY[X'01'], ARRAY[X'00000001'])"))
                .failure()
                .hasErrorCode(CONSTRAINT_VIOLATION)
                .hasMessage("Value of length 1 not allowed for fixed[4] column: map_value.key");
        assertThat(query("INSERT INTO " + table + " (map_value) VALUES MAP(ARRAY[X'00000001'], ARRAY[X'01'])"))
                .failure()
                .hasErrorCode(CONSTRAINT_VIOLATION)
                .hasMessage("Value of length 1 not allowed for fixed[4] column: map_value.value");

        assertThat(query("SELECT * FROM " + table))
                .matches("VALUES (" + validRow + "), (NULL, NULL, NULL, NULL)");

        catalog.dropTable(SESSION, schemaTableName);
    }

    private void testHighlyNestedFieldPartitioningWithTimestampTransform(String partitioning, String partitionDirectoryRegex, Set<String> expectedPartitionDirectories)
    {
        String tableName = "test_highly_nested_field_partitioning_with_timestamp_transform_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, grandparent ROW(parent ROW(ts TIMESTAMP(6), a INT), b INT)) WITH (partitioning = " + partitioning + ")");
        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(1, ROW(ROW(TIMESTAMP '2021-01-01 01:01:01.111111', 1), 1)), " +
                        "(2, ROW(ROW(TIMESTAMP '2022-02-02 02:02:02.222222', 2), 2)), " +
                        "(3, ROW(ROW(TIMESTAMP '2023-03-03 03:03:03.333333', 3), 3)), " +
                        "(4, ROW(ROW(TIMESTAMP '2022-02-02 02:04:04.444444', 4), 4))",
                4);

        assertThat(loadTable(tableName).newScan().planFiles()).hasSize(3);
        Set<String> partitionedDirectories = computeActual("SELECT file_path FROM \"" + tableName + "$files\"")
                .getMaterializedRows().stream()
                .map(entry -> extractPartitionFolder((String) entry.getField(0), partitionDirectoryRegex))
                .flatMap(Optional::stream)
                .collect(toImmutableSet());

        assertThat(partitionedDirectories).isEqualTo(expectedPartitionDirectories);

        assertQuery("SELECT id, grandparent.parent.ts, grandparent.parent.a, grandparent.b FROM " + tableName, "VALUES " +
                "(1, '2021-01-01 01:01:01.111111', 1, 1), " +
                "(2, '2022-02-02 02:02:02.222222', 2, 2), " +
                "(3, '2023-03-03 03:03:03.333333', 3, 3), " +
                "(4, '2022-02-02 02:04:04.444444', 4, 4)");

        assertUpdate("DROP TABLE " + tableName);
    }

    private Optional<String> extractPartitionFolder(String file, String regex)
    {
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(file);
        if (matcher.matches()) {
            return Optional.of(matcher.group(1));
        }
        return Optional.empty();
    }

    private void writeEqualityDeleteToNationTable(Table icebergTable)
            throws Exception
    {
        writeEqualityDeleteToNationTable(icebergTable, Optional.empty(), Optional.empty());
    }

    private void writeEqualityDeleteToNationTable(Table icebergTable, Optional<PartitionSpec> partitionSpec, Optional<PartitionData> partitionData)
            throws Exception
    {
        writeEqualityDeleteToNationTable(icebergTable, partitionSpec, partitionData, ImmutableMap.of("regionkey", 1L));
    }

    private void writeEqualityDeleteToNationTable(
            Table icebergTable,
            Optional<PartitionSpec> partitionSpec,
            Optional<PartitionData> partitionData,
            Map<String, Object> overwriteValues)
            throws Exception
    {
        writeEqualityDeleteToNationTableWithDeleteColumns(icebergTable, partitionSpec, partitionData, overwriteValues, Optional.empty());
    }

    private void writeEqualityDeleteToNationTableWithDeleteColumns(
            Table icebergTable,
            Optional<PartitionSpec> partitionSpec,
            Optional<PartitionData> partitionData,
            Map<String, Object> overwriteValues,
            Optional<List<String>> deleteFileColumns)
            throws Exception
    {
        writeEqualityDeleteForTable(icebergTable, fileSystemFactory, partitionSpec, partitionData, overwriteValues, deleteFileColumns);
    }

    private void writeEqualityDeleteToNationTableWithDeleteColumns(
            Table icebergTable,
            Optional<PartitionSpec> partitionSpec,
            Optional<PartitionData> partitionData,
            Map<String, Object> overwriteValues,
            Schema deleteRowSchema,
            List<Integer> equalityDeleteFieldIds)
            throws Exception
    {
        writeEqualityDeleteForTableWithSchema(icebergTable, fileSystemFactory, partitionSpec, partitionData, deleteRowSchema, equalityDeleteFieldIds, overwriteValues);
    }

    private void writePositionDeletes(Table icebergTable, FileFormat deleteFormat, String dataFilePath, long... positions)
            throws IOException
    {
        FileIO fileIo = FILE_IO_FACTORY.create(fileSystemFactory.create(SESSION));
        EncryptedOutputFile encryptedFile = encryptedOutput(fileIo.newOutputFile(deleteFormat.addExtension("local:///delete_file_" + UUID.randomUUID())), EncryptionKeyMetadata.EMPTY);
        PositionDeleteWriter<Object> writer = positionDeleteWriteBuilder(deleteFormat, encryptedFile).spec(PartitionSpec.unpartitioned()).build();
        try (Closeable ignored = writer) {
            for (long position : positions) {
                writer.write(PositionDelete.create().set(dataFilePath, position));
            }
        }
        icebergTable.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
    }

    private Table updateTableToV2(String tableName)
    {
        BaseTable table = loadTable(tableName);
        TableOperations operations = table.operations();
        TableMetadata currentMetadata = operations.current();
        checkArgument(currentMetadata.formatVersion() != 2, "Format version is already 2: '%s'", tableName);
        operations.commit(currentMetadata, currentMetadata.upgradeToFormatVersion(2));

        return table;
    }

    private BaseTable loadTable(String tableName)
    {
        return IcebergTestUtils.loadTable(tableName, metastore, fileSystemFactory, "hive", "tpch");
    }

    private List<String> columnsWithDictionary(String tableName, int content)
            throws IOException
    {
        String path = (String) computeScalar("SELECT file_path FROM \"" + tableName + "$files\" WHERE content = " + content);
        ParquetMetadata metadata = getParquetFileMetadata(fileSystemFactory.create(SESSION).newInputFile(Location.of(path)));
        return metadata.getBlocks().stream()
                .flatMap(block -> block.columns().stream())
                .filter(column -> column.getEncodingStats().hasDictionaryPages())
                .map(column -> column.getPath().toDotString())
                .collect(toImmutableList());
    }

    private List<String> getActiveFiles(String tableName)
    {
        return computeActual(format("SELECT file_path FROM \"%s$files\" WHERE content = %d", tableName, FileContent.DATA.id())).getOnlyColumn()
                .map(String.class::cast)
                .collect(toImmutableList());
    }
}
