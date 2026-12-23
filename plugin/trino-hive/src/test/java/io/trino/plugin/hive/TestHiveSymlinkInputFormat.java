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

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static io.trino.hive.formats.HiveClassNames.AVRO_SERDE_CLASS;
import static io.trino.hive.formats.HiveClassNames.SYMLINK_TEXT_INPUT_FORMAT_CLASS;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.plugin.hive.TestingHiveUtils.getTrinoFileSystem;
import static io.trino.plugin.hive.TestingHiveUtils.listVisibleFiles;
import static io.trino.plugin.hive.TestingHiveUtils.writeFile;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHiveSymlinkInputFormat
        extends AbstractTestQueryFramework
{
    private static final List<Column> DEFAULT_COLUMNS = List.of(
            new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of()),
            new Column("val", HiveType.HIVE_STRING, Optional.empty(), Map.of()));

    private static final StorageFormat TEXT_SYMLINK_FORMAT = StorageFormat.create(
            HiveStorageFormat.TEXTFILE.getSerde(),
            SYMLINK_TEXT_INPUT_FORMAT_CLASS,
            HiveStorageFormat.TEXTFILE.getOutputFormat());

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder().build();
    }

    @Test
    void testTextFileSymlinkMultiDirectoryAndHiddenFiles()
            throws Exception
    {
        HiveMetastore metastore = getMetastore();
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_symlink_text_" + UUID.randomUUID());
        String tableName = "test_symlink_text_" + randomNameSuffix();
        try {
            Location file1 = tempDir.appendPath("text_data_1/part1.txt");
            Location file2 = tempDir.appendPath("text_data_2/part2.txt");
            Location unlistedInvalidFile = tempDir.appendPath("text_data_1/unlisted_invalid.txt");
            Location symlinkDir = tempDir.appendPath("text_symlink");
            writeFile(fileSystem, file1, "1\u0001alpha\n2\u0001beta\n");
            writeFile(fileSystem, file2, "3\u0001gamma\n");
            writeFile(fileSystem, unlistedInvalidFile, "not_an_int\u0001must_not_be_read\n");
            writeFile(fileSystem, symlinkDir.appendPath("manifest.txt"), file1 + "\n" + file2 + "\n");
            writeFile(fileSystem, symlinkDir.appendPath("_SUCCESS"), "invalid_location_must_be_ignored\n");

            createExternalSymlinkTable(metastore, schema, tableName, DEFAULT_COLUMNS, TEXT_SYMLINK_FORMAT, symlinkDir, Map.of());
            assertQuery("SELECT id, val FROM " + tableName, "VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testSymlinkMissingTargetFails()
            throws Exception
    {
        HiveMetastore metastore = getMetastore();
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_symlink_missing_" + UUID.randomUUID());
        String tableName = "test_symlink_missing_" + randomNameSuffix();
        try {
            Location existingFile = tempDir.appendPath("data/part1.txt");
            Location missingFile = tempDir.appendPath("data/does_not_exist.txt");
            Location symlinkDir = tempDir.appendPath("missing_symlink");
            writeFile(fileSystem, existingFile, "1\u0001alpha\n");
            writeFile(fileSystem, symlinkDir.appendPath("manifest.txt"), existingFile + "\n" + missingFile + "\n");

            createExternalSymlinkTable(metastore, schema, tableName, DEFAULT_COLUMNS, TEXT_SYMLINK_FORMAT, symlinkDir, Map.of());
            assertQueryFails("SELECT id, val FROM " + tableName, ".*contains non-existent path: .*does_not_exist\\.txt.*");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testParquetSymlink()
            throws Exception
    {
        HiveMetastore metastore = getMetastore();
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_symlink_parquet_" + UUID.randomUUID());
        String sourceTable = "test_symlink_parquet_src_" + randomNameSuffix();
        String symlinkTable = "test_symlink_parquet_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE %s (id int, val varchar) WITH (format = 'PARQUET')".formatted(sourceTable));
            assertUpdate("INSERT INTO %s VALUES (10, 'ten'), (20, 'twenty')".formatted(sourceTable), 2);
            Location sourceDir = Location.of(metastore.getTable(schema, sourceTable).orElseThrow().getStorage().getLocation());
            Location symlinkDir = tempDir.appendPath("parquet_symlink");
            writeFile(fileSystem, symlinkDir.appendPath("manifest"), buildDataFileManifest(fileSystem, sourceDir));

            StorageFormat parquetSymlinkFormat = StorageFormat.create(
                    HiveStorageFormat.PARQUET.getSerde(),
                    SYMLINK_TEXT_INPUT_FORMAT_CLASS,
                    HiveStorageFormat.PARQUET.getOutputFormat());
            createExternalSymlinkTable(metastore, schema, symlinkTable, DEFAULT_COLUMNS, parquetSymlinkFormat, symlinkDir, Map.of());
            assertQuery("SELECT id, val FROM " + symlinkTable, "VALUES (10, 'ten'), (20, 'twenty')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + symlinkTable);
            assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testAvroSymlinkWithSchemaLiteral()
            throws Exception
    {
        HiveMetastore metastore = getMetastore();
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_symlink_avro_" + UUID.randomUUID());
        String sourceTable = "test_symlink_avro_src_" + randomNameSuffix();
        String symlinkTable = "test_symlink_avro_" + randomNameSuffix();
        String avroSchemaLiteral =
                """
                {
                  "namespace": "io.trino.test",
                  "name": "avro_symlink",
                  "type": "record",
                  "fields": [
                    { "name": "id", "type": "int" },
                    { "name": "val", "type": "string" },
                    { "name": "extra", "type": "int", "default": 42 }
                  ]
                }
                """;
        try {
            assertUpdate("CREATE TABLE %s (id int, val varchar) WITH (format = 'AVRO')".formatted(sourceTable));
            assertUpdate("INSERT INTO %s VALUES (100, 'avro_one'), (200, 'avro_two')".formatted(sourceTable), 2);
            Location sourceDir = Location.of(metastore.getTable(schema, sourceTable).orElseThrow().getStorage().getLocation());
            Location symlinkDir = tempDir.appendPath("avro_symlink");
            writeFile(fileSystem, symlinkDir.appendPath("manifest"), buildDataFileManifest(fileSystem, sourceDir));

            StorageFormat avroSymlinkFormat = StorageFormat.create(
                    AVRO_SERDE_CLASS,
                    SYMLINK_TEXT_INPUT_FORMAT_CLASS,
                    HiveStorageFormat.AVRO.getOutputFormat());
            List<Column> avroColumns = List.of(
                    new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                    new Column("val", HiveType.HIVE_STRING, Optional.empty(), Map.of()),
                    new Column("extra", HiveType.HIVE_INT, Optional.empty(), Map.of()));
            createExternalSymlinkTable(
                    metastore,
                    schema,
                    symlinkTable,
                    avroColumns,
                    avroSymlinkFormat,
                    symlinkDir,
                    ImmutableMap.of("avro.schema.literal", avroSchemaLiteral));
            assertQuery("SELECT id, val, extra FROM " + symlinkTable, "VALUES (100, 'avro_one', 42), (200, 'avro_two', 42)");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + symlinkTable);
            assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    private HiveMetastore getMetastore()
    {
        return getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
    }

    private static void createExternalSymlinkTable(
            HiveMetastore metastore,
            String schema,
            String tableName,
            List<Column> columns,
            StorageFormat storageFormat,
            Location location,
            Map<String, String> serdeParameters)
    {
        metastore.createTable(
                Table.builder()
                        .setDatabaseName(schema)
                        .setTableName(tableName)
                        .setOwner(Optional.of("hive"))
                        .setTableType("EXTERNAL_TABLE")
                        .setDataColumns(columns)
                        .setParameters(ImmutableMap.of("EXTERNAL", "TRUE"))
                        .withStorage(storage -> storage
                                .setStorageFormat(storageFormat)
                                .setLocation(location.toString())
                                .setSerdeParameters(serdeParameters))
                        .build(),
                NO_PRIVILEGES);
    }

    private static String buildDataFileManifest(TrinoFileSystem fileSystem, Location directory)
            throws Exception
    {
        StringBuilder manifest = new StringBuilder();
        for (Location candidate : listVisibleFiles(fileSystem, directory)) {
            manifest.append(candidate).append('\n');
        }
        assertThat(manifest).isNotEmpty();
        return manifest.toString();
    }
}
