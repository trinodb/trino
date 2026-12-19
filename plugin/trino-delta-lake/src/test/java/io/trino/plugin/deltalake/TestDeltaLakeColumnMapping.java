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
package io.trino.plugin.deltalake;

import com.google.common.collect.ImmutableList;
import io.airlift.json.JsonMapperProvider;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.plugin.deltalake.DeltaLakeConfig.DEFAULT_TRANSACTION_LOG_MAX_CACHED_SIZE;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogJsonEntryPath;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.TransactionLogTail.getEntriesFromJson;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDeltaLakeColumnMapping
        extends AbstractTestQueryFramework
{
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();
    // The col-{uuid} pattern for delta.columnMapping.physicalName
    private static final Pattern PHYSICAL_COLUMN_NAME_PATTERN = Pattern.compile("^col-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Path catalogDir = Files.createTempDirectory("catalog-dir");
        closeAfterClass(() -> deleteRecursively(catalogDir, ALLOW_INSECURE));

        return DeltaLakeQueryRunner.builder()
                .addDeltaProperty("fs.hadoop.enabled", "true")
                .addDeltaProperty("hive.metastore.catalog.dir", catalogDir.toUri().toString())
                .addDeltaProperty("delta.enable-non-concurrent-writes", "true")
                .build();
    }

    @Test
    public void testCreateTableWithColumnMappingMode()
            throws Exception
    {
        testCreateTableColumnMappingMode(tableName -> {
            assertUpdate("CREATE TABLE " + tableName + "(a_int integer, a_row row(x integer)) WITH (column_mapping_mode='id')");
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, row(11))", 1);
        });

        testCreateTableColumnMappingMode(tableName -> {
            assertUpdate("CREATE TABLE " + tableName + "(a_int integer, a_row row(x integer)) WITH (column_mapping_mode='name')");
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, row(11))", 1);
        });
    }

    @Test
    public void testCreateTableAsSelectWithColumnMappingMode()
            throws Exception
    {
        testCreateTableColumnMappingMode(tableName ->
                assertUpdate("CREATE TABLE " + tableName + " WITH (column_mapping_mode='id')" +
                        " AS SELECT 1 AS a_int, CAST(row(11) AS row(x integer)) AS a_row", 1));

        testCreateTableColumnMappingMode(tableName ->
                assertUpdate("CREATE TABLE " + tableName + " WITH (column_mapping_mode='name')" +
                        " AS SELECT 1 AS a_int, CAST(row(11) AS row(x integer)) AS a_row", 1));
    }

    @Test
    public void testPartitionFilterPushdown()
    {
        testPartitionFilterPushdown("id");
        testPartitionFilterPushdown("name");
        testPartitionFilterPushdown("none");
    }

    private void testPartitionFilterPushdown(String columnMappingMode)
    {
        String tableName = "test_partition_filter_pushdown_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + "(id integer, part date) WITH (column_mapping_mode = '" + columnMappingMode + "', partitioned_by = ARRAY['part'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, DATE '2026-01-01'), (2, DATE '2026-01-02')", 2);

        assertThat(query("SELECT id FROM " + tableName + " WHERE part = DATE '2026-01-01'"))
                .describedAs(columnMappingMode)
                .isFullyPushedDown()
                .matches("VALUES 1");

        assertUpdate("DELETE FROM " + tableName + " WHERE part = DATE '2026-01-01'", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (2, DATE '2026-01-02')");

        assertUpdate("DROP TABLE " + tableName);
    }

    private void testCreateTableColumnMappingMode(Consumer<String> createTable)
            throws IOException
    {
        String tableName = "test_create_table_column_mapping_mode_" + randomNameSuffix();
        createTable.accept(tableName);

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1, CAST(row(11) AS row(x integer)))");

        String tableLocation = getTableLocation(tableName);
        MetadataEntry metadata = loadMetadataEntry(0, Path.of(tableLocation));

        assertThat(metadata.getConfiguration()).containsEntry("delta.columnMapping.maxColumnId", "3"); // 3 comes from a_int + a_row + a_row.x

        JsonNode schema = JSON_MAPPER.readTree(metadata.getSchemaString());
        List<JsonNode> fields = ImmutableList.copyOf(schema.get("fields").iterator());
        assertThat(fields).hasSize(2);
        JsonNode intColumn = fields.get(0);
        JsonNode rowColumn = fields.get(1);
        List<JsonNode> rowFields = ImmutableList.copyOf(rowColumn.get("type").get("fields").iterator());
        assertThat(rowFields).hasSize(1);
        JsonNode nestedInt = rowFields.get(0);

        // Verify delta.columnMapping.id and delta.columnMapping.physicalName values
        assertThat(intColumn.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(1);
        assertThat(intColumn.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);

        assertThat(rowColumn.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(3);
        assertThat(rowColumn.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);

        assertThat(nestedInt.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(2);
        assertThat(nestedInt.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);

        assertUpdate("DROP TABLE " + tableName);
    }

    private String getTableLocation(String tableName)
    {
        Pattern locationPattern = Pattern.compile(".*location = '(.*?)'.*", Pattern.DOTALL);
        Matcher m = locationPattern.matcher((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue());
        if (m.find()) {
            String location = m.group(1);
            verify(!m.find(), "Unexpected second match");
            return location;
        }
        throw new IllegalStateException("Location not found in SHOW CREATE TABLE result");
    }

    private static MetadataEntry loadMetadataEntry(long entryNumber, Path tableLocation)
            throws IOException
    {
        TrinoFileSystem fileSystem = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);
        DeltaLakeTransactionLogEntry transactionLog = getEntriesFromJson(entryNumber, fileSystem.newInputFile(getTransactionLogJsonEntryPath(tableLocation.resolve("_delta_log").toString(), entryNumber)), DEFAULT_TRANSACTION_LOG_MAX_CACHED_SIZE)
                .orElseThrow()
                .getEntriesList(fileSystem).stream()
                .filter(log -> log.getMetaData() != null)
                .collect(onlyElement());
        return transactionLog.getMetaData();
    }
}
