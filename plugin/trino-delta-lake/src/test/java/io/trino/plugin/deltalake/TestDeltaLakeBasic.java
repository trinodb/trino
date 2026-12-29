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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.io.Resources;
import io.airlift.json.JsonMapperProvider;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.ViewColumn;
import io.trino.metadata.ViewDefinition;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.CdcEntry;
import io.trino.plugin.deltalake.transactionlog.DeletionVectorEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.ColumnMappingMode;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointSchemaManager;
import io.trino.plugin.deltalake.transactionlog.checkpoint.TransactionLogTail;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeJsonFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeParquetFileStatistics;
import io.trino.plugin.hive.parquet.TrinoParquetDataSource;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SqlDate;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.Type;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingSession;
import io.trino.testing.services.junit.SequentialMethods;
import io.trino.testing.sql.TestTable;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterators.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.plugin.deltalake.DeltaLakeConfig.DEFAULT_TRANSACTION_LOG_MAX_CACHED_SIZE;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_INVALID_SCHEMA;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.TestingDeltaLakeUtils.copyDirectoryContents;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeParquetStatisticsUtils.convertParquetToJsonStatistics;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractPartitionColumns;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractSchema;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.getColumnsMetadata;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.VARIANT_SHREDDING_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.VARIANT_SHREDDING_PREVIEW_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogJsonEntryPath;
import static io.trino.plugin.deltalake.util.DeltaLakeWriteUtils.createDataFilePath;
import static io.trino.spi.connector.SaveMode.FAIL;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.SqlDecimal.decimal;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.String.format;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.time.ZoneOffset.UTC;
import static java.time.temporal.ChronoUnit.HOURS;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.stream.Collectors.joining;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.util.Files.fileNamesIn;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods
public class TestDeltaLakeBasic
        extends AbstractTestQueryFramework
{
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();

    private static final String DELETION_VECTOR_TABLE_STATISTICS = "\"stats\":\"{\\\"numRecords\\\":2,\\\"minValues\\\":{\\\"a\\\":1,\\\"b\\\":11}," +
            "\\\"maxValues\\\":{\\\"a\\\":2,\\\"b\\\":22},\\\"nullCount\\\":{\\\"a\\\":0,\\\"b\\\":0},\\\"tightBounds\\\":false}\"";

    private static final List<ResourceTable> PERSON_TABLES = ImmutableList.of(
            new ResourceTable("person", "databricks73/person"),
            new ResourceTable("person_without_last_checkpoint", "databricks73/person_without_last_checkpoint"),
            new ResourceTable("person_without_old_jsons", "databricks73/person_without_old_jsons"),
            new ResourceTable("person_without_checkpoints", "databricks73/person_without_checkpoints"));

    private static final List<ResourceTable> OTHER_TABLES = ImmutableList.of(
            new ResourceTable("allow_column_defaults", "deltalake/allow_column_defaults"),
            new ResourceTable("stats_with_minmax_nulls", "deltalake/stats_with_minmax_nulls"),
            new ResourceTable("no_column_stats", "databricks73/no_column_stats"),
            new ResourceTable("liquid_clustering", "deltalake/liquid_clustering"),
            new ResourceTable("liquid_clustering_multi_column", "deltalake/liquid_clustering_multi_column"),
            new ResourceTable("region_91_lts", "databricks91/region"),
            new ResourceTable("region_104_lts", "databricks104/region"),
            new ResourceTable("region_113_lts", "databricks113/region"),
            new ResourceTable("region_122_lts", "databricks122/region"),
            new ResourceTable("region_133_lts", "databricks133/region"),
            new ResourceTable("region_143_lts", "databricks143/region"),
            new ResourceTable("timestamp_ntz", "databricks131/timestamp_ntz"),
            new ResourceTable("timestamp_ntz_partition", "databricks131/timestamp_ntz_partition"),
            new ResourceTable("uniform_hudi", "deltalake/uniform_hudi"),
            new ResourceTable("uniform_iceberg_v1", "databricks133/uniform_iceberg_v1"),
            new ResourceTable("uniform_iceberg_v2", "databricks143/uniform_iceberg_v2"),
            new ResourceTable("unsupported_writer_version", "deltalake/unsupported_writer_version"),
            new ResourceTable("variant", "databricks153/variant"),
            new ResourceTable("variant_types", "databricks153/variant_types"),
            new ResourceTable("variant_shredding", "deltalake/variant_shredding"),
            new ResourceTable("type_widening", "databricks153/type_widening"),
            new ResourceTable("type_widening_partition", "databricks153/type_widening_partition"),
            new ResourceTable("type_widening_nested", "databricks153/type_widening_nested"),
            new ResourceTable("in_commit_timestamp_history_read", "deltalake/in_commit_timestamp_history_read"));

    // The col-{uuid} pattern for delta.columnMapping.physicalName
    private static final Pattern PHYSICAL_COLUMN_NAME_PATTERN = Pattern.compile("^col-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");

    private static final TrinoFileSystem FILE_SYSTEM = HDFS_FILE_SYSTEM_FACTORY.create(SESSION);

    private final ZoneId jvmZone = ZoneId.systemDefault();
    private final ZoneId vilnius = ZoneId.of("Europe/Vilnius");
    private final ZoneId kathmandu = ZoneId.of("Asia/Kathmandu");

    private Path catalogDir;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        catalogDir = Files.createTempDirectory("catalog-dir");
        closeAfterClass(() -> deleteRecursively(catalogDir, ALLOW_INSECURE));

        return DeltaLakeQueryRunner.builder()
                .addDeltaProperty("fs.hadoop.enabled", "true")
                .addDeltaProperty("hive.metastore.catalog.dir", catalogDir.toUri().toString())
                .addDeltaProperty("delta.register-table-procedure.enabled", "true")
                .addDeltaProperty("delta.enable-non-concurrent-writes", "true")
                .addDeltaProperty("delta.transaction-log.max-cached-file-size", "0B") // Tests json log streaming code path
                .build();
    }

    @BeforeAll
    public void registerTables()
    {
        for (ResourceTable table : Iterables.concat(PERSON_TABLES, OTHER_TABLES)) {
            String dataPath = getResourceLocation(table.resourcePath()).toExternalForm();
            getQueryRunner().execute(
                    format("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')", table.tableName(), dataPath));
        }
    }

    private URL getResourceLocation(String resourcePath)
    {
        return getClass().getClassLoader().getResource(resourcePath);
    }

    /**
     * @see databricks173.parquet_column_index_with_non_stats_column
     */
    @Test
    public void testLoadingParquetColumnIndexWithNonStatsColumn()
            throws Exception
    {
        String tableName = "test_parquet_column_index_with_non_stats_column_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks173/parquet_column_index_with_non_stats_column").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT * FROM " + tableName + " WHERE x > 1 and y IS NOT NULL"))
                .matches("VALUES (3, TIMESTAMP '2026-01-01 10:10:10.000000 UTC')");
    }

    /**
     * @see duckdb155.timestamp_micros
     */
    @Test
    public void testTimestampMicrosWithMillisecondStatistics()
            throws Exception
    {
        String tableName = "test_timestamp_micros_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("duckdb155/timestamp_micros").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT id FROM " + tableName + " WHERE ts > TIMESTAMP '2020-08-26 01:02:03.456 UTC'"))
                .matches("VALUES 2");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see duckdb155.timestamp_micros
     */
    @Test
    public void testDeleteWithDeletionVectorFromTimestampMicros()
            throws Exception
    {
        String tableName = "test_timestamp_micros_deletion_vector_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("duckdb155/timestamp_micros").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Writing the deletion vector recomputes the file statistics from its parquet footer, which records microseconds
        assertUpdate("DELETE FROM " + tableName + " WHERE id = 1", 1);
        assertThat(getEntriesFromJson(1, tableLocation.resolve("_delta_log").toString()))
                .filteredOn(entry -> entry.getAdd() != null)
                .singleElement()
                .satisfies(entry -> assertThat(entry.getAdd().getDeletionVector()).isPresent());

        assertThat(query("SELECT id FROM " + tableName + " WHERE ts < TIMESTAMP '2021-01-01 00:00:00 UTC'"))
                .matches("VALUES 2");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see duckdb155.timestamp_micros_checkpoint
     */
    @Test
    public void testTimestampMicrosCheckpointStatistics()
            throws Exception
    {
        String tableName = "test_timestamp_micros_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("duckdb155/timestamp_micros_checkpoint").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2020-08-26 01:02:03.456789 UTC'"))
                .matches("VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see duckdb155.timestamp_in_row_statistics
     */
    @Test
    public void testCheckpointWithTimestampInRowStatistics()
            throws Exception
    {
        String tableName = "test_timestamp_in_row_statistics_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("duckdb155/timestamp_in_row_statistics").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertUpdate("INSERT INTO " + tableName + " VALUES (2, ROW(TIMESTAMP '2024-01-15 10:30:00.123456 UTC'))", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, ROW(TIMESTAMP '2024-01-15 10:30:00.654321 UTC'))", 1);
        assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet"))).isTrue();

        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE r.ts = TIMESTAMP '2020-08-26 01:02:03.456789 UTC'"))
                .matches("VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see trino481.timestamp_tz_millis
     */
    @Test
    public void testUpdateTimestampWithTimeZoneWrittenByLegacyTrino()
            throws Exception
    {
        String tableName = "test_legacy_tz_millis_update_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("trino481/timestamp_tz_millis").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertUpdate("UPDATE " + tableName + " SET id = 10 WHERE id = 1", 1);
        assertThat(query("SELECT id, ts FROM " + tableName))
                .matches("VALUES " +
                        "(10, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE))");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2024-01-15 10:30:00.123 UTC'"))
                .matches("VALUES 10");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see trino481.timestamp_tz_millis
     */
    @Test
    public void testOptimizeTimestampWithTimeZoneWrittenByLegacyTrino()
            throws Exception
    {
        String tableName = "test_legacy_tz_millis_optimize_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("trino481/timestamp_tz_millis").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertUpdate("INSERT INTO " + tableName + " VALUES (4, TIMESTAMP '2025-03-01 08:15:00.123456 UTC')", 1);
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");
        assertThat(query("SELECT count(*) FROM " + tableName + " WHERE \"$path\" LIKE '%20260616_153121_00027_zke25%'")).matches("VALUES BIGINT '0'");
        assertThat(query("SELECT id, ts FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2025-03-01 08:15:00.123456 UTC')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts > TIMESTAMP '2024-06-20 16:45:30.456 UTC'"))
                .matches("VALUES 4");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see trino481.timestamp_tz_millis
     */
    @Test
    public void testReadTimestampWithTimeZoneWrittenByLegacyTrino()
            throws Exception
    {
        String tableName = "test_legacy_tz_millis_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("trino481/timestamp_tz_millis").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Legacy millisecond data surfaces at microsecond precision, read losslessly (no 1000x scaling)
        assertThat(query("SELECT id, ts FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE))");

        // Predicate pushdown matches a legacy value coerced to microseconds
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2024-01-15 10:30:00.123 UTC'"))
                .matches("VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see trino481.timestamp_tz_millis
     */
    @Test
    public void testInsertIntoTimestampWithTimeZoneWrittenByLegacyTrino()
            throws Exception
    {
        String tableName = "test_legacy_tz_millis_insert_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("trino481/timestamp_tz_millis").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertUpdate("INSERT INTO " + tableName + " VALUES (4, TIMESTAMP '2025-03-01 08:15:00.123456 UTC')", 1);

        // Reads span the legacy millisecond file and the new microsecond file
        assertThat(query("SELECT id, ts FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2025-03-01 08:15:00.123456 UTC')");

        // Predicate pushdown against the legacy file and the new file
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2024-01-15 10:30:00.123 UTC'"))
                .matches("VALUES 1");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2025-03-01 08:15:00.123456 UTC'"))
                .matches("VALUES 4");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see trino481.timestamp_tz_millis_checkpoint
     */
    @Test
    public void testReadTimestampWithTimeZoneCheckpointWrittenByLegacyTrino()
            throws Exception
    {
        String tableName = "test_legacy_tz_millis_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("trino481/timestamp_tz_millis_checkpoint").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // The active files and their statistics come from the legacy checkpoint, whose stats_parsed struct is millisecond-encoded
        assertThat(query("SELECT id, ts FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2024-11-05 09:15:45.789000 UTC')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2024-11-05 09:15:45.789 UTC'"))
                .matches("VALUES 4");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts > TIMESTAMP '2024-06-01 00:00:00 UTC'"))
                .matches("VALUES 2, 4");

        // Two more commits reach the checkpoint interval, so the new checkpoint is built from the legacy statistics plus a microsecond file
        assertUpdate("INSERT INTO " + tableName + " VALUES (5, TIMESTAMP '2025-03-01 08:15:00.123456 UTC')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (6, TIMESTAMP '2025-03-01 08:15:00.123 UTC')", 1);
        assertThat(tableLocation.resolve("_delta_log/00000000000000000004.checkpoint.parquet")).exists();

        assertThat(query("SELECT id, ts FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2024-11-05 09:15:45.789000 UTC'), " +
                        "(5, TIMESTAMP '2025-03-01 08:15:00.123456 UTC'), " +
                        "(6, TIMESTAMP '2025-03-01 08:15:00.123000 UTC')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2024-11-05 09:15:45.789 UTC'"))
                .matches("VALUES 4");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts = TIMESTAMP '2025-03-01 08:15:00.123456 UTC'"))
                .matches("VALUES 5");
        assertThat(query("SELECT id FROM " + tableName + " WHERE ts > TIMESTAMP '2025-03-01 08:15:00.123 UTC'"))
                .matches("VALUES 5");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see trino481.timestamp_tz_millis_partitioned
     */
    @Test
    public void testReadTimestampWithTimeZonePartitionWrittenByLegacyTrino()
            throws Exception
    {
        String tableName = "test_legacy_tz_millis_partitioned_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("trino481/timestamp_tz_millis_partitioned").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Version 2 is a legacy checkpoint whose partitionValues_parsed struct is millisecond-encoded
        assertThat(query("SELECT id, part FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2024-11-05 09:15:45.789000 UTC')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2024-06-20 16:45:30.456 UTC'"))
                .matches("VALUES 2");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part > TIMESTAMP '2024-06-01 00:00:00 UTC'"))
                .matches("VALUES 2, 4");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part IS NULL"))
                .matches("VALUES 3");
        assertThat((String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 2"))
                .contains("/part=2024-06-20 16%3A45%3A30.456/");

        // Version 1 predates the checkpoint, so its partition values come from the JSON log only
        assertThat(query("SELECT id, part FROM " + tableName + " FOR VERSION AS OF 1"))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE))");
        assertThat(query("SELECT id FROM " + tableName + " FOR VERSION AS OF 1 WHERE part = TIMESTAMP '2024-01-15 10:30:00.123 UTC'"))
                .matches("VALUES 1");

        // Two more commits reach the checkpoint interval, so the new checkpoint carries both legacy and microsecond partitions
        assertUpdate("INSERT INTO " + tableName + " VALUES (5, TIMESTAMP '2025-03-01 08:15:00.123456 UTC')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (6, TIMESTAMP '2025-03-01 08:15:00.123 UTC')", 1);
        assertThat(tableLocation.resolve("_delta_log/00000000000000000004.checkpoint.parquet")).exists();

        assertThat(query("SELECT id, part FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2024-11-05 09:15:45.789000 UTC'), " +
                        "(5, TIMESTAMP '2025-03-01 08:15:00.123456 UTC'), " +
                        "(6, TIMESTAMP '2025-03-01 08:15:00.123000 UTC')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2024-11-05 09:15:45.789 UTC'"))
                .matches("VALUES 4");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2025-03-01 08:15:00.123456 UTC'"))
                .matches("VALUES 5");
        assertThat((String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 5"))
                .contains("/part=2025-03-01 08%3A15%3A00.123456/");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see trino484.timestamp_ntz_partitioned
     */
    @Test
    public void testReadTimestampPartitionCheckpointWrittenByLegacyTrino()
            throws Exception
    {
        String tableName = "test_legacy_ntz_millis_partitioned_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("trino484/timestamp_ntz_partitioned").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Version 2 is a legacy checkpoint whose partitionValues_parsed struct holds the partition values truncated to milliseconds
        assertThat(query("SELECT id, part FROM " + tableName))
                .matches("VALUES (1, TIMESTAMP '2024-01-01 00:00:00.123456'), (2, TIMESTAMP '2024-01-01 00:00:00.123999')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2024-01-01 00:00:00.123456'"))
                .matches("VALUES 1");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part > TIMESTAMP '2024-01-01 00:00:00.123500'"))
                .matches("VALUES 2");
        // A low bound within the first millisecond of the timestamp range floors to the type minimum
        assertThat(query("SELECT id FROM " + tableName + " WHERE part >= TIMESTAMP '-290308-12-21 19:59:05.224500'"))
                .matches("VALUES 1, 2");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see databricks192.timestamp_tz_partition
     */
    @Test
    public void testReadTimestampWithTimeZonePartitionWrittenByDatabricks()
            throws Exception
    {
        String tableName = "test_databricks_tz_partition_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks192/timestamp_tz_partition").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Version 2 is a checkpoint whose partitionValues_parsed struct stores the partition as INT96, and the data files carry the partition column too
        assertThat(query("SELECT id, part FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2024-11-05 09:15:45.789000 UTC')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2024-06-20 16:45:30.456 UTC'"))
                .matches("VALUES 2");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part > TIMESTAMP '2024-06-01 00:00:00 UTC'"))
                .matches("VALUES 2, 4");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part IS NULL"))
                .matches("VALUES 3");
        assertThat((String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 2"))
                .contains("/part=2024-06-20 16%3A45%3A30.456/");

        // Version 1 predates the checkpoint, so its partition values come from the JSON log in Databricks' 2024-01-15T10:30:00.123000Z form
        assertThat(query("SELECT id, part FROM " + tableName + " FOR VERSION AS OF 1"))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE))");
        assertThat(query("SELECT id FROM " + tableName + " FOR VERSION AS OF 1 WHERE part = TIMESTAMP '2024-01-15 10:30:00.123 UTC'"))
                .matches("VALUES 1");

        // Two more commits reach the checkpoint interval, so the new checkpoint carries both Databricks and Trino partitions
        assertUpdate("INSERT INTO " + tableName + " VALUES (5, TIMESTAMP '2025-03-01 08:15:00.123456 UTC')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (6, TIMESTAMP '2025-03-01 08:15:00.123 UTC')", 1);
        assertThat(tableLocation.resolve("_delta_log/00000000000000000004.checkpoint.parquet")).exists();

        assertThat(query("SELECT id, part FROM " + tableName))
                .matches("VALUES " +
                        "(1, TIMESTAMP '2024-01-15 10:30:00.123000 UTC'), " +
                        "(2, TIMESTAMP '2024-06-20 16:45:30.456000 UTC'), " +
                        "(3, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)), " +
                        "(4, TIMESTAMP '2024-11-05 09:15:45.789000 UTC'), " +
                        "(5, TIMESTAMP '2025-03-01 08:15:00.123456 UTC'), " +
                        "(6, TIMESTAMP '2025-03-01 08:15:00.123000 UTC')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2024-11-05 09:15:45.789 UTC'"))
                .matches("VALUES 4");
        assertThat(query("SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2025-03-01 08:15:00.123456 UTC'"))
                .matches("VALUES 5");
        assertThat((String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 5"))
                .contains("/part=2025-03-01 08%3A15%3A00.123456/");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDescribeTable()
    {
        for (ResourceTable table : PERSON_TABLES) {
            // the schema is actually defined in the transaction log
            assertQuery(
                    format("DESCRIBE %s", table.tableName()),
                    "VALUES " +
                            "('name', 'varchar', '', ''), " +
                            "('age', 'integer', '', ''), " +
                            "('married', 'boolean', '', ''), " +
                            "('gender', 'varchar', '', ''), " +
                            "('phones', 'array(row(\"number\" varchar, \"label\" varchar))', '', ''), " +
                            "('address', 'row(\"street\" varchar, \"city\" varchar, \"state\" varchar, \"zip\" varchar)', '', ''), " +
                            "('income', 'double', '', '')");
        }
    }

    @Test
    public void testSimpleQueries()
    {
        for (ResourceTable table : PERSON_TABLES) {
            assertQuery(format("SELECT COUNT(*) FROM %s", table.tableName()), "VALUES 12");
            assertQuery(format("SELECT income FROM %s WHERE name = 'Bob'", table.tableName()), "VALUES 99000.00");
            assertQuery(format("SELECT name FROM %s WHERE name LIKE 'B%%'", table.tableName()), "VALUES ('Bob'), ('Betty')");
            assertQuery(format("SELECT DISTINCT gender FROM %s", table.tableName()), "VALUES ('M'), ('F'), (null)");
            assertQuery(format("SELECT DISTINCT age FROM %s", table.tableName()), "VALUES (21), (25), (28), (29), (30), (42)");
            assertQuery(format("SELECT name FROM %s WHERE age = 42", table.tableName()), "VALUES ('Alice'), ('Emma')");
        }
    }

    @Test
    public void testBinaryDataFilePathsForCtasInsertAndReplace()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_binary_paths_",
                "WITH (partitioned_by = ARRAY['part'], object_store_layout_enabled = true) AS SELECT * FROM (VALUES (1, 'one'), (2, 'two')) t(id, part)")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));

            List<AddFileEntry> ctasFiles = getAddedFiles(0, tableLocation);
            assertBinaryDataFiles(tableLocation, ctasFiles);
            assertThat(ctasFiles)
                    .extracting(file -> file.getCanonicalPartitionValues().get("part"))
                    .containsExactlyInAnyOrder(Optional.of("one"), Optional.of("two"));
            assertQuery("SELECT id FROM " + table.getName() + " WHERE part = 'one'", "VALUES 1");

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 'one'), (4, 'three')", 2);
            List<AddFileEntry> insertFiles = getAddedFiles(1, tableLocation);
            assertBinaryDataFiles(tableLocation, insertFiles);
            assertThat(insertFiles)
                    .extracting(file -> file.getCanonicalPartitionValues().get("part"))
                    .containsExactlyInAnyOrder(Optional.of("one"), Optional.of("three"));
            assertQuery("SELECT * FROM " + table.getName(), "VALUES (1, 'one'), (2, 'two'), (3, 'one'), (4, 'three')");

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (partitioned_by = ARRAY['part'], object_store_layout_enabled = true) " +
                    "AS SELECT * FROM (VALUES (5, 'five')) t(id, part)", 1);
            List<AddFileEntry> replaceFiles = getAddedFiles(2, tableLocation);
            assertBinaryDataFiles(tableLocation, replaceFiles);
            assertThat(replaceFiles)
                    .extracting(file -> file.getCanonicalPartitionValues().get("part"))
                    .containsExactly(Optional.of("five"));
            assertQuery("SELECT * FROM " + table.getName(), "VALUES (5, 'five')");
        }
    }

    @Test
    public void testBinaryDataFilePathsIgnoreRandomPrefixLength()
            throws Exception
    {
        String tableName = "test_random_prefix_length_" + randomNameSuffix();
        Path tableLocation = registerCaseSensitiveTableWithRandomPrefixMetadata(tableName, true, 0);
        try {
            MetadataEntry metadataEntry = loadMetadataEntry(0, tableLocation);
            assertThat(metadataEntry.getConfiguration())
                    .containsEntry("delta.randomizeFilePrefixes", "true")
                    .containsEntry("delta.randomPrefixLength", "0");

            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 11)", 1);
            assertBinaryDataFiles(tableLocation, getAddedFiles(1, tableLocation));
            assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11)");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testBinaryDataFilePathsForMergeDeleteAndOptimize()
            throws Exception
    {
        String tableName = "test_binary_merge_optimize_" + randomNameSuffix();
        Session singleWriterSession = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                .build();
        assertUpdate(singleWriterSession, "CREATE TABLE " + tableName + " WITH (object_store_layout_enabled = true) AS " +
                "SELECT * FROM (VALUES (1, 'one'), (2, 'two')) t(id, name)", 2);
        try {
            Path tableLocation = Path.of(URI.create(getTableLocation(tableName)));
            String originalPath = (String) computeScalar("SELECT DISTINCT \"$path\" FROM " + tableName);

            assertUpdate(singleWriterSession, "MERGE INTO " + tableName + " target USING (VALUES 1) source(id) ON target.id = source.id " +
                    "WHEN MATCHED THEN UPDATE SET name = 'updated'", 1);
            List<AddFileEntry> mergeFiles = getAddedFiles(1, tableLocation);
            assertBinaryDataFiles(tableLocation, mergeFiles);
            assertThat((String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = 2"))
                    .isNotEqualTo(originalPath);
            assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'updated'), (2, 'two')");

            assertUpdate(singleWriterSession, "INSERT INTO " + tableName + " VALUES (3, 'three'), (4, 'four')", 2);
            assertUpdate(singleWriterSession, "DELETE FROM " + tableName + " WHERE id = 3", 1);
            assertBinaryDataFiles(tableLocation, getAddedFiles(3, tableLocation));
            assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'updated'), (2, 'two'), (4, 'four')");

            assertUpdate(singleWriterSession, "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");
            List<AddFileEntry> optimizeFiles = getAddedFiles(4, tableLocation);
            assertBinaryDataFiles(tableLocation, optimizeFiles);
            assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'updated'), (2, 'two'), (4, 'four')");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testBinaryChangeDataFeedPaths()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_binary_cdf_",
                "(id integer, part varchar) WITH (change_data_feed_enabled = true, partitioned_by = ARRAY['part'], object_store_layout_enabled = true)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'one')", 1);
            assertUpdate("UPDATE " + table.getName() + " SET id = 2 WHERE id = 1", 1);

            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));
            List<CdcEntry> cdcFiles = getEntriesFromJson(2, tableLocation.resolve("_delta_log").toString()).stream()
                    .map(DeltaLakeTransactionLogEntry::getCDC)
                    .filter(Objects::nonNull)
                    .collect(toImmutableList());
            assertThat(cdcFiles).isNotEmpty();
            cdcFiles.forEach(file -> {
                assertThat(file.getPath()).startsWith("_change_data/");
                assertBinaryDataFilePath(file.getPath().substring("_change_data/".length()));
                assertThat(file.getPath()).doesNotContain("part=");
                assertThat(file.getPartitionValues()).containsEntry("part", "one");
                assertThat(Files.isRegularFile(tableLocation.resolve(file.getPath()))).isTrue();
            });
            assertQuery(
                    "SELECT id, part, _change_type, _commit_version FROM TABLE(system.table_changes(CURRENT_SCHEMA, '" + table.getName() + "', 1))",
                    "VALUES (1, 'one', 'update_preimage', CAST(2 AS BIGINT)), " +
                            "(2, 'one', 'update_postimage', CAST(2 AS BIGINT))");
        }
    }

    @Test
    void testDatabricks91()
    {
        assertThat(query("SELECT * FROM region_91_lts"))
                .skippingTypesCheck() // name and comment columns are unbounded varchar in Delta Lake and bounded varchar in TPCH
                .matches("SELECT * FROM tpch.tiny.region");
    }

    @Test
    void testDatabricks104()
    {
        assertThat(query("SELECT * FROM region_104_lts"))
                .skippingTypesCheck() // name and comment columns are unbounded varchar in Delta Lake and bounded varchar in TPCH
                .matches("SELECT * FROM tpch.tiny.region");
    }

    @Test
    void testDatabricks113()
    {
        assertThat(query("SELECT * FROM region_113_lts"))
                .skippingTypesCheck() // name and comment columns are unbounded varchar in Delta Lake and bounded varchar in TPCH
                .matches("SELECT * FROM tpch.tiny.region");
    }

    @Test
    void testDatabricks122()
    {
        assertThat(query("SELECT * FROM region_122_lts"))
                .skippingTypesCheck() // name and comment columns are unbounded varchar in Delta Lake and bounded varchar in TPCH
                .matches("SELECT * FROM tpch.tiny.region");
    }

    @Test
    void testDatabricks133()
    {
        assertThat(query("SELECT * FROM region_133_lts"))
                .skippingTypesCheck() // name and comment columns are unbounded varchar in Delta Lake and bounded varchar in TPCH
                .matches("SELECT * FROM tpch.tiny.region");
    }

    @Test
    void testDatabricks143()
    {
        assertThat(query("SELECT * FROM region_143_lts"))
                .skippingTypesCheck() // name and comment columns are unbounded varchar in Delta Lake and bounded varchar in TPCH
                .matches("SELECT * FROM tpch.tiny.region");
    }

    @Test
    public void testNoColumnStats()
    {
        // The table was created with delta.dataSkippingNumIndexedCols=0 property
        assertQuery("SELECT c_str FROM no_column_stats WHERE c_int = 42", "VALUES 'foo'");
    }

    /**
     * @see deltalake.column_mapping_mode_id
     * @see deltalake.column_mapping_mode_name
     */
    @Test
    public void testAddNestedColumnWithColumnMappingMode()
            throws Exception
    {
        testAddNestedColumnWithColumnMappingMode("id");
        testAddNestedColumnWithColumnMappingMode("name");
    }

    private void testAddNestedColumnWithColumnMappingMode(String columnMappingMode)
            throws Exception
    {
        // The table contains 'x' column with column mapping mode
        String tableName = "test_add_column_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/column_mapping_mode_" + columnMappingMode).toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertThat(query("DESCRIBE " + tableName)).result().projected("Column", "Type").skippingTypesCheck().matches("VALUES ('x', 'integer')");
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN second_col row(a array(integer), b map(integer, integer), c row(field integer))");
        MetadataEntry metadata = loadMetadataEntry(1, tableLocation);
        assertThat(metadata.getConfiguration()).containsEntry(
                "delta.columnMapping.maxColumnId",
                "6"); // +5 comes from second_col + second_col.a + second_col.b + second_col.c + second_col.c.field

        JsonNode schema = JSON_MAPPER.readTree(metadata.getSchemaString());
        List<JsonNode> fields = ImmutableList.copyOf(schema.get("fields").iterator());
        assertThat(fields).hasSize(2);
        JsonNode columnX = fields.get(0);
        JsonNode columnY = fields.get(1);

        List<JsonNode> rowFields = ImmutableList.copyOf(columnY.get("type").get("fields").iterator());
        assertThat(rowFields).hasSize(3);
        JsonNode nestedArray = rowFields.get(0);
        JsonNode nestedMap = rowFields.get(1);
        JsonNode nestedRow = rowFields.get(2);

        // Verify delta.columnMapping.id and delta.columnMapping.physicalName values
        assertThat(columnX.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(1);
        assertThat(columnX.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);
        assertThat(columnY.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(6);
        assertThat(columnY.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);

        assertThat(nestedArray.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(2);
        assertThat(nestedArray.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);

        assertThat(nestedMap.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(3);
        assertThat(nestedMap.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);

        assertThat(nestedRow.get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(5);
        assertThat(nestedRow.get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);
        assertThat(getOnlyElement(nestedRow.get("type").get("fields").iterator()).get("metadata").get("delta.columnMapping.id").asInt()).isEqualTo(4);
        assertThat(getOnlyElement(nestedRow.get("type").get("fields").iterator()).get("metadata").get("delta.columnMapping.physicalName").asString()).containsPattern(PHYSICAL_COLUMN_NAME_PATTERN);

        // Repeat adding a new column and verify the existing fields are preserved
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN third_col row(a array(integer), b map(integer, integer), c row(field integer))");
        MetadataEntry thirdMetadata = loadMetadataEntry(2, tableLocation);
        JsonNode latestSchema = JSON_MAPPER.readTree(thirdMetadata.getSchemaString());
        List<JsonNode> latestFields = ImmutableList.copyOf(latestSchema.get("fields").iterator());
        assertThat(latestFields).hasSize(3);
        JsonNode latestColumnX = latestFields.get(0);
        JsonNode latestColumnY = latestFields.get(1);
        assertThat(latestColumnX).isEqualTo(columnX);
        assertThat(latestColumnY).isEqualTo(columnY);

        assertThat(thirdMetadata.getConfiguration())
                .containsEntry("delta.columnMapping.maxColumnId", "11");
        assertThat(thirdMetadata.getSchemaString())
                .containsPattern("(delta\\.columnMapping\\.id.*?){11}")
                .containsPattern("(delta\\.columnMapping\\.physicalName.*?){11}");
    }

    /**
     * @see databricks164.test_write_checkpoint_on_schema_change
     */
    @Test
    void testDatabricksWriteCheckpointOnSchemaChange()
            throws Exception
    {
        String tableName = "test_dbx_write_checkpoint_on_schema_change" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks164/test_write_checkpoint_on_schema_change").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        Path tableLocationPath = Path.of(getTableLocation(tableName).replace("file://", ""));

        // verify checkpoint at version 3 not exists
        // alter table to add a new column not treated as schema change, thus no new checkpoint should be created
        assertThat(Files.exists(tableLocationPath.resolve("_delta_log/00000000000000000003.checkpoint.parquet"))).isFalse();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 4"))
                .matches("VALUES (4, varchar 'version4')");

        // verify checkpoint at version 5 exists
        // alter table to drop a column treated as schema change, thus new checkpoint should be created
        assertThat(Files.exists(tableLocationPath.resolve("_delta_log/00000000000000000005.checkpoint.parquet"))).isTrue();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 6"))
                .matches("VALUES varchar 'version6'");

        // verify checkpoint at version 7 exists
        // alter table to rename a column treated as schema change, thus new checkpoint should be created
        assertThat(Files.exists(tableLocationPath.resolve("_delta_log/00000000000000000007.checkpoint.parquet"))).isTrue();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 8"))
                .matches("VALUES varchar 'version8'");

        // verify checkpoint at version 9 exists
        // alter table to change column type treated as schema change, thus new checkpoint should be created
        assertThat(Files.exists(tableLocationPath.resolve("_delta_log/00000000000000000009.checkpoint.parquet"))).isTrue();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 10"))
                .matches("VALUES 10");

        // verify checkpoint at version 11 exists
        // alter table to change column type back treated as schema change, thus new checkpoint should be created
        assertThat(Files.exists(tableLocationPath.resolve("_delta_log/00000000000000000011.checkpoint.parquet"))).isTrue();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 12"))
                .matches("VALUES varchar 'version12'");
    }

    @Test
    void testCheckpointTimestampStatisticsEncoding()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_checkpoint_timestamp_statistics", "(ts timestamp(6) with time zone) WITH (checkpoint_interval = 2)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES TIMESTAMP '2024-01-15 10:30:00.123456 UTC'", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES TIMESTAMP '2024-01-15 10:30:00.654321 UTC'", 1);
            Path checkpoint = Path.of(getTableLocation(table.getName()).replace("file://", "")).resolve("_delta_log/00000000000000000002.checkpoint.parquet");

            TrinoParquetDataSource dataSource = new TrinoParquetDataSource(new LocalInputFile(checkpoint.toFile()), ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats());
            MessageType schema = MetadataReader.readFooter(dataSource, Optional.empty()).getFileMetaData().getSchema();
            for (String bound : List.of("minvalues", "maxvalues")) {
                assertThat(schema.getType("add", "stats_parsed", bound, "ts").getLogicalTypeAnnotation())
                        .isEqualTo(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS));
            }
        }
    }

    @Test
    void testDecimalStatisticsAsJsonNumbers()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_decimal_statistics_as_json_numbers", "(d decimal(38, 18), part integer) WITH (partitioned_by = ARRAY['part'], checkpoint_interval = 2)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (12345678901234567890.123456789012345678, 1)", 1);

            // Spark writes decimal statistics as JSON numbers rather than strings
            Path transactionLog = Path.of(getTableLocation(table.getName()).replace("file://", "")).resolve("_delta_log/00000000000000000001.json");
            String trinoLog = Files.readString(transactionLog);
            String sparkLog = trinoLog.replace("\\\"12345678901234567890.123456789012345678\\\"", "12345678901234567890.123456789012345678");
            assertThat(sparkLog).isNotEqualTo(trinoLog);
            Files.writeString(transactionLog, sparkLog);
            // Hadoop's local file system fails the read when the log no longer matches its checksum file
            Files.delete(transactionLog.resolveSibling(".00000000000000000001.json.crc"));
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));

            assertThat(query("SELECT d FROM " + table.getName() + " WHERE d = 12345678901234567890.123456789012345678"))
                    .matches("VALUES 12345678901234567890.123456789012345678");
            assertThat(query("SELECT data.d.min, data.d.max FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES (12345678901234567890.123456789012345678, 12345678901234567890.123456789012345678)");

            // The checkpoint is written from the edited log and must keep the exact maximum; the second file lowers the minimum
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (0, 1)", 1);
            assertThat(transactionLog.resolveSibling("00000000000000000002.checkpoint.parquet")).exists();
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));

            assertThat(query("SELECT d FROM " + table.getName() + " WHERE d = 12345678901234567890.123456789012345678"))
                    .matches("VALUES 12345678901234567890.123456789012345678");
            assertThat(query("SELECT data.d.max FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES 12345678901234567890.123456789012345678");
        }
    }

    @Test
    @Timeout(30)
    void testDecimalStatisticsWithExtremeExponents()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_decimal_statistics_with_extreme_exponents", "(d decimal(38, 18), part integer) WITH (partitioned_by = ARRAY['part'], checkpoint_interval = 2)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1.5, 1)", 1);

            // No decimal column has a bound with these exponents, so they are read as double: the maximum overflows and is ignored, the minimum underflows to zero
            Path transactionLog = Path.of(getTableLocation(table.getName()).replace("file://", "")).resolve("_delta_log/00000000000000000001.json");
            String trinoLog = Files.readString(transactionLog);
            String editedLog = trinoLog
                    .replace("\\\"minValues\\\":{\\\"d\\\":\\\"1.500000000000000000\\\"}", "\\\"minValues\\\":{\\\"d\\\":1e-100000000}")
                    .replace("\\\"maxValues\\\":{\\\"d\\\":\\\"1.500000000000000000\\\"}", "\\\"maxValues\\\":{\\\"d\\\":1e100000000}");
            assertThat(editedLog).contains("1e-100000000}", "1e100000000}");
            Files.writeString(transactionLog, editedLog);
            Files.delete(transactionLog.resolveSibling(".00000000000000000001.json.crc"));
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));

            assertThat(query("SELECT d FROM " + table.getName() + " WHERE d = 1.5"))
                    .matches("VALUES CAST(1.5 AS decimal(38, 18))");
            assertThat(query("SELECT data.d.min, data.d.max FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES (CAST(0 AS decimal(38, 18)), CAST(NULL AS decimal(38, 18)))");

            // As before, the checkpoint the second file triggers fails on the overflowed maximum and is not written
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2.5, 1)", 1);
            assertThat(transactionLog.resolveSibling("00000000000000000002.checkpoint.parquet")).doesNotExist();
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));

            assertThat(query("SELECT d FROM " + table.getName() + " WHERE d = 1.5"))
                    .matches("VALUES CAST(1.5 AS decimal(38, 18))");
        }
    }

    @Test
    void testDataFileTimestampEncoding()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_data_file_timestamp", "(ts timestamp(6) with time zone)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES TIMESTAMP '2024-01-15 10:30:00.123456 UTC'", 1);
            Path dataFile = Path.of(URI.create((String) computeScalar("SELECT \"$path\" FROM " + table.getName())));

            TrinoParquetDataSource dataSource = new TrinoParquetDataSource(new LocalInputFile(dataFile.toFile()), ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats());
            PrimitiveType column = MetadataReader.readFooter(dataSource, Optional.empty()).getFileMetaData().getSchema().getType("ts").asPrimitiveType();
            assertThat(column.getPrimitiveTypeName()).isEqualTo(INT64);
            assertThat(column.getLogicalTypeAnnotation()).isEqualTo(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS));
        }
    }

    @Test
    void testViewKeepsStoredTimestampPrecision()
    {
        try (TestTable table = newTrinoTable("test_view_timestamp_precision", "AS SELECT TIMESTAMP '2024-01-15 10:30:00.123456 UTC' ts")) {
            String viewName = "test_view_timestamp_precision_" + randomNameSuffix();
            Session session = getSession();
            QualifiedObjectName view = new QualifiedObjectName(session.getCatalog().orElseThrow(), session.getSchema().orElseThrow(), viewName);
            ViewDefinition definition = new ViewDefinition(
                    "SELECT ts FROM " + table.getName(),
                    session.getCatalog(),
                    session.getSchema(),
                    ImmutableList.of(new ViewColumn("ts", TIMESTAMP_TZ_MILLIS.getTypeId(), Optional.empty())),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableList.of());
            getQueryRunner().inTransaction(session, transactionSession -> {
                getQueryRunner().getPlannerContext().getMetadata().createView(transactionSession, view, definition, ImmutableMap.of(), FAIL);
                return null;
            });
            try {
                assertThat(query("SELECT ts FROM " + viewName))
                        .matches("VALUES TIMESTAMP '2024-01-15 10:30:00.123 UTC'");

                assertUpdate("CREATE OR REPLACE VIEW " + viewName + " AS SELECT ts FROM " + table.getName());
                assertThat(query("SELECT ts FROM " + viewName))
                        .matches("VALUES TIMESTAMP '2024-01-15 10:30:00.123456 UTC'");
            }
            finally {
                assertUpdate("DROP VIEW " + viewName);
            }
        }
    }

    @Test
    void testCheckpointWithTimestampWithTimeZoneInRow()
    {
        try (TestTable table = newTrinoTable("test_checkpoint_timestamp_tz_in_row", "(id int, r row(ts timestamp(6) with time zone)) WITH (checkpoint_interval = 2)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, ROW(TIMESTAMP '2024-01-15 10:30:00.123456 UTC'))", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, ROW(TIMESTAMP '2024-01-15 10:30:00.654321 UTC'))", 1);
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet"))).isTrue();

            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE r.ts = TIMESTAMP '2024-01-15 10:30:00.654321 UTC'"))
                    .matches("VALUES 2");
        }
    }

    @Test
    void testWriteCheckpointOnSchemaChange()
    {
        try (TestTable table = newTrinoTable("test_write_checkpoint_on_schema_change", "(x int) WITH (checkpoint_interval = 2)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));

            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1", 1);
            // generate checkpoint at version 2
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES 1, 2");
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet"))).isTrue();

            // alter table to add a new column at version 3
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (x int, y varchar) WITH (checkpoint_interval = 20)");
            // alter table to add a new column not treated as schema change, thus no new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000003.checkpoint.parquet"))).isFalse();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (4, 'version4')", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES (4, varchar 'version4')");

            // alter table to drop a column at version 5
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (y varchar) WITH (checkpoint_interval = 20)");
            // alter table to drop a column treated as schema change, thus new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000005.checkpoint.parquet"))).isTrue();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 'version6'", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES varchar 'version6'");

            // alter table to rename a column at version 7
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (z varchar) WITH (checkpoint_interval = 20)");
            // alter table to rename a column treated as schema change, thus new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000007.checkpoint.parquet"))).isTrue();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 'version8'", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES varchar 'version8'");

            // alter table to change column type at version 9
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (z int) WITH (checkpoint_interval = 20)");
            // alter table to change column type treated as schema change, thus new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000009.checkpoint.parquet"))).isTrue();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 10", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES 10");

            // alter table to change column type back at version 11, test change type again
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (z varchar) WITH (checkpoint_interval = 20)");
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000011.checkpoint.parquet"))).isTrue();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 'version12'", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES varchar 'version12'");
        }
    }

    @Test
    void testCheckpointAfterRenamingColumnWithUpperCasePhysicalName()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_checkpoint_rename_upper_case_physical_name", "(x int, y int) WITH (column_mapping_mode = 'name', checkpoint_interval = 3)")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));

            // A table that enabled column mapping later keeps its column names, here an upper case X, as physical names
            String physicalName = (String) getColumnsMetadata(loadMetadataEntry(0, tableLocation)).get("x").get("delta.columnMapping.physicalName");
            rewriteTransactionLog(0, tableLocation, log -> log
                    .replace(physicalName, "X")
                    .replace("\\\"name\\\":\\\"x\\\"", "\\\"name\\\":\\\"X\\\""));
            assertThat(getColumnsMetadata(loadMetadataEntry(0, tableLocation)).get("X")).containsEntry("delta.columnMapping.physicalName", "X");
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));

            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN x TO z");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1)", 1);
            assertThat(getAddedFiles(2, tableLocation).getFirst().getStats().orElseThrow().getMinValues().orElseThrow()).containsKey("X");

            // Older versions keyed the statistics by the lower case physical name, which matches no column
            rewriteTransactionLog(2, tableLocation, log -> log.replace("\\\"X\\\":", "\\\"x\\\":"));
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            // The insert reaches the checkpoint interval at version 3
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 2)", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000003.checkpoint.parquet")).exists();
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("TABLE " + table.getName())).matches("VALUES (1, 1), (2, 2)");

            // The checkpoint keeps the statistics of the file written under the lower case name, so the file is still pruned
            Session withoutParquetStatistics = Session.builder(getSession())
                    .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "parquet_ignore_statistics", "true")
                    .build();
            assertQueryStats(
                    withoutParquetStatistics,
                    "SELECT y FROM " + table.getName() + " WHERE z > 1",
                    queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(1),
                    result -> assertThat(result.getOnlyValue()).isEqualTo(2));
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                    ('z', null, 2.0, 0.0, null, 1, 2),
                    ('y', null, 2.0, 0.0, null, 1, 2),
                    (null, null, null, null, 2.0, null, null)
                    """);

            assertUpdate("UPDATE " + table.getName() + " SET y = 3 WHERE z = 1", 1);
            assertThat(getAddedFiles(4, tableLocation).getFirst().getStats().orElseThrow().getMinValues().orElseThrow()).containsKey("X");
            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE OPTIMIZE");
            assertThat(getAddedFiles(5, tableLocation).getFirst().getStats().orElseThrow().getMinValues().orElseThrow()).containsKey("X");
        }
    }

    @Test
    void testCheckpointAfterDroppingColumn()
    {
        try (TestTable table = newTrinoTable("test_checkpoint_drop_column", "(x int, y int, z int) WITH (column_mapping_mode = 'name', checkpoint_interval = 2)")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1, 1)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 2, 2)", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet")).exists();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 3, 3)", 1);
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN y");
            // The checkpoint at version 5 carries over two files from the checkpoint at version 2 and one from the log, each with statistics for the dropped column
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (4, 4)", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000005.checkpoint.parquet")).exists();
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("TABLE " + table.getName())).matches("VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                    ('x', null, 4.0, 0.0, null, 1, 4),
                    ('z', null, 4.0, 0.0, null, 1, 4),
                    (null, null, null, null, 4.0, null, null)
                    """);
        }
    }

    @Test
    void testCheckpointWithoutColumnBounds()
    {
        // Statistics for boolean and varbinary columns have no minimum or maximum
        try (TestTable table = newTrinoTable("test_checkpoint_without_bounds", "(b boolean, v varbinary) WITH (checkpoint_interval = 1)")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (true, X'01')", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000001.checkpoint.parquet")).exists();
            // The checkpoint at version 2 carries over the file from the checkpoint at version 1
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (false, X'02')", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet")).exists();
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("TABLE " + table.getName())).matches("VALUES (true, X'01'), (false, X'02')");
        }
    }

    @Test
    void testCheckpointAfterNestedFieldChanges()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_checkpoint_nested_field_changes", "(x int, r row(a int, b int)) WITH (column_mapping_mode = 'name', checkpoint_interval = 3)")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));
            MetadataEntry metadataEntry = loadMetadataEntry(0, tableLocation);
            DeltaLakeColumnMetadata rowColumn = extractSchema(metadataEntry, loadProtocolEntry(0, tableLocation), TESTING_TYPE_MANAGER).getLast();
            List<String> fieldNames = ((RowType) rowColumn.physicalColumnType()).getFields().stream()
                    .map(field -> field.getName().orElseThrow())
                    .collect(toImmutableList());

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, row(1, 1))", 1);
            addNestedStatistics(1, tableLocation, rowColumn.physicalName(), fieldNames);
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, row(2, 2))", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, row(3, 3))", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000003.checkpoint.parquet")).exists();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (4, row(4, 4))", 1);
            addNestedStatistics(4, tableLocation, rowColumn.physicalName(), fieldNames);
            List<String> filesWithNestedStatistics = ImmutableList.of(getAddedFiles(1, tableLocation).getFirst().getPath(), getAddedFiles(4, tableLocation).getFirst().getPath());

            // Another engine drops the field a, so b becomes the first field
            appendRowFieldsChange(5, tableLocation, fields -> fields.remove(0), ImmutableMap.of());
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            // The checkpoint at version 6 carries over the file of version 1 from the checkpoint at version 3 and the file of version 4 from the log, each with statistics for a
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (5, row(5))", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000006.checkpoint.parquet")).exists();

            // Another engine adds the field c
            int columnId = Integer.parseInt(metadataEntry.getConfiguration().get("delta.columnMapping.maxColumnId")) + 1;
            appendRowFieldsChange(
                    7,
                    tableLocation,
                    fields -> fields.addObject()
                            .put("name", "c")
                            .put("type", "integer")
                            .put("nullable", true)
                            .putObject("metadata")
                            .put("delta.columnMapping.id", columnId)
                            .put("delta.columnMapping.physicalName", "c"),
                    ImmutableMap.of("delta.columnMapping.maxColumnId", String.valueOf(columnId)));
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (6, row(6, 6))", 1);
            // The checkpoint at version 9 carries over the files of versions 1 and 4 from the checkpoint at version 6, whose statistics have no c
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (7, row(7, 7))", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000009.checkpoint.parquet")).exists();

            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("SELECT x, r.b, r.c FROM " + table.getName()))
                    .matches("VALUES (1, 1, NULL), (2, 2, NULL), (3, 3, NULL), (4, 4, NULL), (5, 5, NULL), (6, 6, 6), (7, 7, 7)");
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                    ('x', null, 7.0, 0.0, null, 1, 7),
                    ('r', null, null, null, null, null, null),
                    (null, null, null, null, 7.0, null, null)
                    """);

            // Both checkpoints keep the statistics of b, which moved to the first field, and have none for the added c
            String fieldB = fieldNames.get(1);
            for (long checkpointVersion : ImmutableList.of(6L, 9L)) {
                Map<String, DeltaLakeJsonFileStatistics> checkpointStatistics = readCheckpointStatistics(checkpointVersion, tableLocation);
                for (String file : filesWithNestedStatistics) {
                    DeltaLakeJsonFileStatistics statistics = checkpointStatistics.get(file);
                    assertThat(statistics.getMinValues().orElseThrow()).containsEntry(rowColumn.physicalName(), ImmutableMap.of(fieldB, 11L));
                    assertThat(statistics.getMaxValues().orElseThrow()).containsEntry(rowColumn.physicalName(), ImmutableMap.of(fieldB, 21L));
                    assertThat(statistics.getNullCount().orElseThrow()).containsEntry(rowColumn.physicalName(), ImmutableMap.of(fieldB, 1L));
                }
            }
        }
    }

    @Test
    void testWriteCheckpointOnSchemaChangeCTAS()
    {
        try (TestTable table = newTrinoTable("test_write_checkpoint_on_schema_change", "(x int) WITH (checkpoint_interval = 2)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));

            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1", 1);
            // generate checkpoint at version 2
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES 1, 2");
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet"))).isTrue();

            // alter table to add a new column at version 3
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (checkpoint_interval = 20) AS SELECT 3 x, CAST('version3' AS varchar) y", 1);
            // alter table to add a new column not treated as schema change, thus no new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000003.checkpoint.parquet"))).isFalse();
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES (3, varchar 'version3')");

            // alter table to drop a column at version 4
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (checkpoint_interval = 20) AS SELECT CAST('version4' AS varchar) y", 1);
            // alter table to drop a column treated as schema change, thus new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000004.checkpoint.parquet"))).isTrue();
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES varchar 'version4'");

            // alter table to rename a column at version 5
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (checkpoint_interval = 20) AS SELECT CAST('version5' AS varchar) z", 1);
            // alter table to rename a column treated as schema change, thus new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000005.checkpoint.parquet"))).isTrue();
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES varchar 'version5'");

            // alter table to change column type at version 6
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (checkpoint_interval = 20) AS SELECT 6 z", 1);
            // alter table to change column type treated as schema change, thus new checkpoint should be created
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000006.checkpoint.parquet"))).isTrue();
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES 6");

            // alter table to change column type back at version 7, test change type again
            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " WITH (checkpoint_interval = 20) AS SELECT CAST('version7' AS varchar) z", 1);
            assertThat(Files.exists(tableLocation.resolve("_delta_log/00000000000000000007.checkpoint.parquet"))).isTrue();
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES varchar 'version7'");
        }
    }

    @Test
    void testCheckpointDropsEntriesSupersededAfterPreviousCheckpoint()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_checkpoint_superseded_entries", "(x int) WITH (checkpoint_interval = 2)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2", 2);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 3", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet")).exists();

            // version 3 removes the file holding 1 and 2, and adds a file holding only 2
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 4", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000004.checkpoint.parquet")).exists();

            // metadata, protocol, three adds and one remove
            assertThat(JSON_MAPPER.readTree(Files.readString(tableLocation.resolve("_delta_log/_last_checkpoint"))).get("size").asLong())
                    .isEqualTo(6);
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES 2, 3, 4");
        }
    }

    @Test
    void testCheckpointKeepsDeletionVectorEntriesDistinctByVector()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_checkpoint_deletion_vector_entries", "(x int) WITH (checkpoint_interval = 2, deletion_vectors_enabled = true)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            // version 2 removes the plain file and adds it back with a deletion vector
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertThat(Files.readString(tableLocation.resolve("_delta_log/00000000000000000002.json"))).contains("\"deletionVector\"");
            assertThat(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet")).exists();

            // version 3 removes the file with the first deletion vector and adds it with a second one
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);
            assertThat(Files.readString(tableLocation.resolve("_delta_log/00000000000000000003.json"))).contains("\"deletionVector\"");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 4", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000004.checkpoint.parquet")).exists();

            // metadata, protocol, the plain file remove, the first vector remove, the second vector add and the new file add
            assertThat(JSON_MAPPER.readTree(Files.readString(tableLocation.resolve("_delta_log/_last_checkpoint"))).get("size").asLong())
                    .isEqualTo(6);
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES 3, 4");
        }
    }

    @Test
    void testCheckpointCarriesTransactionEntriesFromPreviousCheckpoint()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_checkpoint_transaction_entries", "(x int) WITH (checkpoint_interval = 3)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1", 1);
            Files.writeString(
                    tableLocation.resolve("_delta_log/00000000000000000002.json"),
                    "{\"commitInfo\":{\"timestamp\":1,\"operation\":\"STREAMING UPDATE\"}}\n{\"txn\":{\"appId\":\"streaming-app\",\"version\":7,\"lastUpdated\":1}}\n");
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 3", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000003.checkpoint.parquet")).exists();
            // metadata, protocol, one transaction and two adds
            assertThat(JSON_MAPPER.readTree(Files.readString(tableLocation.resolve("_delta_log/_last_checkpoint"))).get("size").asLong())
                    .isEqualTo(5);

            assertUpdate("INSERT INTO " + table.getName() + " VALUES 4", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 5", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 6", 1);
            assertThat(tableLocation.resolve("_delta_log/00000000000000000006.checkpoint.parquet")).exists();
            // the transaction entry read from the previous checkpoint is carried into the new one
            assertThat(JSON_MAPPER.readTree(Files.readString(tableLocation.resolve("_delta_log/_last_checkpoint"))).get("size").asLong())
                    .isEqualTo(8);
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES 1, 3, 4, 5, 6");
        }
    }

    @Test
    void testCreateOrReplacePreservesFeatures()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_preserves_features_", "(x int) WITH (deletion_vectors_enabled = true)")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("deletion_vectors_enabled = true");

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (x int)");
            // verify deletion_vector_enabled is preserved after CREATE OR REPLACE TABLE
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            ProtocolEntry protocolEntry = loadProtocolEntry(1, tableLocation);
            assertThat(protocolEntry.readerFeaturesContains("deletionVectors")).isTrue();
            assertThat(protocolEntry.writerFeaturesContains("deletionVectors")).isTrue();

            // deletion_vectors_enabled is not enabled, since we created the table without it
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("deletion_vectors_enabled = true");
        }
    }

    @Test
    void testCreateOrReplaceWithDeletionVectors()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_deletion_vectors", "(x int) WITH (deletion_vectors_enabled = true)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertThat(getEntriesFromJson(2, getTableLocation(table.getName()) + "/_delta_log"))
                    .filteredOn(entry -> entry.getAdd() != null)
                    .anySatisfy(entry -> assertThat(entry.getAdd().getDeletionVector()).isPresent());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " (x int)");
            assertQueryReturnsEmptyResult("SELECT * FROM " + table.getName());
        }
    }

    @Test
    void testCreateOrReplaceAsSelectWithDeletionVectors()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_create_or_replace_as_select_deletion_vectors", "(x int) WITH (deletion_vectors_enabled = true)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertThat(getEntriesFromJson(2, getTableLocation(table.getName()) + "/_delta_log"))
                    .filteredOn(entry -> entry.getAdd() != null)
                    .anySatisfy(entry -> assertThat(entry.getAdd().getDeletionVector()).isPresent());

            assertUpdate("CREATE OR REPLACE TABLE " + table.getName() + " AS SELECT 4 x", 1);
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES 4");
        }
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/24121
    void testPartitionValuesParsedCheckpoint()
            throws Exception
    {
        for (ColumnMappingMode mode : List.of(ColumnMappingMode.ID, ColumnMappingMode.NAME, ColumnMappingMode.NONE)) {
            testPartitionValuesParsedCheckpoint(mode, "boolean", ImmutableList.of("true", "false"), ImmutableList.of(true, false));
            testPartitionValuesParsedCheckpoint(mode, "tinyint", ImmutableList.of("10", "20"), ImmutableList.of(Byte.valueOf("10"), Byte.valueOf("20")));
            testPartitionValuesParsedCheckpoint(mode, "smallint", ImmutableList.of("100", "200"), ImmutableList.of((short) 100, (short) 200));
            testPartitionValuesParsedCheckpoint(mode, "integer", ImmutableList.of("1000", "2000"), ImmutableList.of(1000, 2000));
            testPartitionValuesParsedCheckpoint(mode, "bigint", ImmutableList.of("10000", "20000"), ImmutableList.of(10000L, 20000L));
            testPartitionValuesParsedCheckpoint(mode, "real", ImmutableList.of("REAL '1.23'", "REAL '4.56'"), ImmutableList.of(1.23f, 4.56f));
            testPartitionValuesParsedCheckpoint(mode, "double", ImmutableList.of("DOUBLE '12.34'", "DOUBLE '56.78'"), ImmutableList.of(12.34d, 56.78d));
            testPartitionValuesParsedCheckpoint(
                    mode,
                    "decimal(3,2)",
                    ImmutableList.of("0.12", "3.45"),
                    ImmutableList.of(decimal("0.12", createDecimalType(3, 2)), decimal("3.45", createDecimalType(3, 2))));
            testPartitionValuesParsedCheckpoint(mode, "varchar", ImmutableList.of("'alice'", "'bob'"), ImmutableList.of("alice", "bob"));
            testPartitionValuesParsedCheckpoint(
                    mode,
                    "date",
                    ImmutableList.of("DATE '1970-01-01'", "DATE '9999-12-31'"),
                    ImmutableList.of(new SqlDate((int) LocalDate.of(1970, 1, 1).toEpochDay()), new SqlDate((int) LocalDate.of(9999, 12, 31).toEpochDay())));
            testPartitionValuesParsedCheckpoint(
                    mode,
                    "timestamp(6)",
                    ImmutableList.of("TIMESTAMP '1969-12-31 23:59:59.999500'", "TIMESTAMP '2024-01-01 00:00:00.123456'"),
                    ImmutableList.of(SqlTimestamp.newInstance(6, -500L, 0), SqlTimestamp.newInstance(6, 1704067200123456L, 0)));
            testPartitionValuesParsedCheckpoint(
                    mode,
                    "timestamp with time zone",
                    ImmutableList.of("TIMESTAMP '1969-12-31 23:59:59.999999 +00:00'", "TIMESTAMP '1970-01-02 00:00:00.123456 +00:00'"),
                    ImmutableList.of(SqlTimestampWithTimeZone.newInstance(6, -1, 999_000_000, UTC_KEY), SqlTimestampWithTimeZone.newInstance(6, 86400123L, 456_000_000, UTC_KEY)));
            // array, map, row, varbinary types are unsupported as partition column type. This is tested in TestDeltaLakeConnectorTest.testCreateTableWithUnsupportedPartitionType.
        }
    }

    private void testPartitionValuesParsedCheckpoint(ColumnMappingMode columnMappingMode, String inputType, List<String> inputValues, List<Object> expectedPartitionValuesParsed)
            throws Exception
    {
        checkArgument(inputValues.size() == 2, "inputValues size must be 2");
        checkArgument(expectedPartitionValuesParsed.size() == 2, "expectedPartitionValuesParsed size must be 2");

        try (TestTable table = newTrinoTable(
                "test_partition_values_parsed_checkpoint",
                "(x int, part " + inputType + ") WITH (checkpoint_interval = 2, column_mapping_mode = '" + columnMappingMode + "', partitioned_by = ARRAY['part'])")) {
            for (String inputValue : inputValues) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (" + inputValues.indexOf(inputValue) + ", " + inputValue + ")", 1);
            }
            // Read the table state from the checkpoint, so the partition predicate is pushed down into it
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertQuery("SELECT x FROM " + table.getName() + " WHERE part = " + inputValues.getFirst(), "VALUES 0");

            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            Path checkpoint = tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet");

            MetadataEntry metadataEntry = loadMetadataEntry(0, tableLocation);
            ProtocolEntry protocolEntry = loadProtocolEntry(0, tableLocation);

            DeltaLakeColumnHandle partitionColumn = extractPartitionColumns(metadataEntry, protocolEntry, TESTING_TYPE_MANAGER).stream().collect(onlyElement());
            String physicalColumnName = partitionColumn.basePhysicalColumnName();
            if (columnMappingMode == ColumnMappingMode.ID || columnMappingMode == ColumnMappingMode.NAME) {
                assertThat(physicalColumnName).matches(PHYSICAL_COLUMN_NAME_PATTERN);
            }
            else {
                assertThat(physicalColumnName).isEqualTo("part");
            }

            int partitionValuesParsedFieldPosition = 6;
            RowType addEntryType = new CheckpointSchemaManager(TESTING_TYPE_MANAGER).getAddEntryType(metadataEntry, protocolEntry, _ -> true, true, true, true);

            RowType.Field partitionValuesParsedField = addEntryType.getFields().get(partitionValuesParsedFieldPosition);
            assertThat(partitionValuesParsedField.getName().orElseThrow()).matches("partitionValues_parsed");
            RowType partitionValuesParsedType = (RowType) partitionValuesParsedField.getType();
            assertThat(partitionValuesParsedType.getFields().stream().collect(onlyElement()).getName().orElseThrow()).isEqualTo(physicalColumnName);

            TrinoParquetDataSource dataSource = new TrinoParquetDataSource(new LocalInputFile(checkpoint.toFile()), ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats());
            ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
            try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, ImmutableList.of(addEntryType), List.of("add"))) {
                List<Object> actual = new ArrayList<>();
                SourcePage page = reader.nextPage();
                while (page != null) {
                    Block block = page.getBlock(0);
                    for (int i = 0; i < block.getPositionCount(); i++) {
                        List<?> add = (List<?>) addEntryType.getObjectValue(block, i);
                        if (add == null) {
                            continue;
                        }
                        actual.add(((List<?>) add.get(partitionValuesParsedFieldPosition)).stream().collect(onlyElement()));
                    }
                    page = reader.nextPage();
                }
                assertEqualsIgnoreOrder(actual, expectedPartitionValuesParsed);
            }
        }
    }

    /**
     * @see deltalake.column_mapping_mode_id
     * @see deltalake.column_mapping_mode_name
     */
    @Test
    public void testOptimizeWithColumnMappingMode()
            throws Exception
    {
        testOptimizeWithColumnMappingMode("id");
        testOptimizeWithColumnMappingMode("name");
    }

    private void testOptimizeWithColumnMappingMode(String columnMappingMode)
            throws Exception
    {
        // The table contains 'x' column with column mapping mode
        String tableName = "test_optimize_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/column_mapping_mode_" + columnMappingMode).toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertThat(query("DESCRIBE " + tableName)).result().projected("Column", "Type").skippingTypesCheck().matches("VALUES ('x', 'integer')");
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        MetadataEntry originalMetadata = loadMetadataEntry(0, tableLocation);
        JsonNode schema = JSON_MAPPER.readTree(originalMetadata.getSchemaString());
        List<JsonNode> fields = ImmutableList.copyOf(schema.get("fields").iterator());
        assertThat(fields).hasSize(1);
        JsonNode column = fields.get(0);
        String physicalName = column.get("metadata").get("delta.columnMapping.physicalName").asString();
        int id = column.get("metadata").get("delta.columnMapping.id").asInt();

        assertUpdate("INSERT INTO " + tableName + " VALUES 10", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES 20", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES NULL", 1);
        // For optimize we need to set task_min_writer_count to 1, otherwise it will create more than one file.
        assertUpdate(Session.builder(getQueryRunner().getDefaultSession())
                        .setSystemProperty("task_min_writer_count", "1")
                        .build(),
                "ALTER TABLE " + tableName + " EXECUTE OPTIMIZE");

        // Verify 'add' entry contains the expected physical name in the stats
        List<DeltaLakeTransactionLogEntry> transactionLog = getEntriesFromJson(4, tableLocation.resolve("_delta_log").toString());
        assertThat(transactionLog).hasSize(5);
        assertThat(transactionLog.get(0).getCommitInfo()).isNotNull();
        assertThat(transactionLog.get(1).getRemove()).isNotNull();
        assertThat(transactionLog.get(2).getRemove()).isNotNull();
        assertThat(transactionLog.get(3).getRemove()).isNotNull();
        assertThat(transactionLog.get(4).getAdd()).isNotNull();
        AddFileEntry addFileEntry = transactionLog.get(4).getAdd();
        DeltaLakeFileStatistics stats = addFileEntry.getStats().orElseThrow();
        assertThat(stats.getMinValues().orElseThrow()).containsEntry(physicalName, 10);
        assertThat(stats.getMaxValues().orElseThrow()).containsEntry(physicalName, 20);
        assertThat(stats.getNullCount(physicalName).orElseThrow()).isEqualTo(1);

        // Verify optimized parquet file contains the expected physical id and name
        TrinoInputFile inputFile = new LocalInputFile(tableLocation.resolve(addFileEntry.getPath()).toFile());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(
                new TrinoParquetDataSource(inputFile, ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats()),
                Optional.empty());
        FileMetadata fileMetaData = parquetMetadata.getFileMetaData();
        PrimitiveType physicalType = getOnlyElement(fileMetaData.getSchema().getColumns().iterator()).getPrimitiveType();
        assertThat(physicalType.getName()).isEqualTo(physicalName);
        if (columnMappingMode.equals("id")) {
            assertThat(physicalType.getId().intValue()).isEqualTo(id);
        }
        else {
            assertThat(physicalType.getId()).isNull();
        }
    }

    @Test
    void testDeleteWithColumnMappingIdReadsColumnsByFieldId()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_delete_column_mapping_id", "(x int, y varchar) WITH (column_mapping_mode = 'id', deletion_vectors_enabled = false, change_data_feed_enabled = true)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'keep'), (2, 'delete')", 2);

            // Give the columns new physical names in the log, so the data file's column names no longer match and only field ids connect them
            List<JsonNode> fields = ImmutableList.copyOf(JSON_MAPPER.readTree(loadMetadataEntry(0, tableLocation).getSchemaString()).get("fields").iterator());
            for (String logFile : List.of("00000000000000000000.json", "00000000000000000001.json")) {
                Path logPath = tableLocation.resolve("_delta_log").resolve(logFile);
                String log = Files.readString(logPath);
                for (JsonNode field : fields) {
                    String physicalName = field.get("metadata").get("delta.columnMapping.physicalName").asString();
                    log = log.replace(physicalName, "renamed-" + physicalName);
                }
                Files.writeString(logPath, log);
                // Hadoop's local file system fails the read when the log no longer matches its checksum file
                Files.delete(logPath.resolveSibling("." + logFile + ".crc"));
            }
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            // Add a column the data file lacks, so reads of the file fill it with NULL
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN z int");
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES (1, VARCHAR 'keep', CAST(NULL AS integer)), (2, VARCHAR 'delete', NULL)");

            // The delete rewrites the file, and the rewrite and its change data must read the rows by field id as well
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES (1, VARCHAR 'keep', CAST(NULL AS integer))");
            assertThat(query("SELECT x, y, z, _change_type, _commit_version FROM TABLE(system.table_changes(CURRENT_SCHEMA, '" + table.getName() + "'))"))
                    .matches(
                            """
                            VALUES
                                (1, VARCHAR 'keep', CAST(NULL AS integer), VARCHAR 'insert', BIGINT '1'),
                                (2, VARCHAR 'delete', NULL, VARCHAR 'insert', BIGINT '1'),
                                (2, VARCHAR 'delete', NULL, VARCHAR 'delete', BIGINT '3')
                            """);
        }
    }

    /**
     * @see deltalake.column_mapping_mode_id
     * @see deltalake.column_mapping_mode_name
     */
    @Test
    public void testDropColumnWithColumnMappingMode()
            throws Exception
    {
        testDropColumnWithColumnMappingMode("id");
        testDropColumnWithColumnMappingMode("name");
    }

    private void testDropColumnWithColumnMappingMode(String columnMappingMode)
            throws Exception
    {
        // The table contains 'x' column with column mapping mode
        String tableName = "test_add_column_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/column_mapping_mode_" + columnMappingMode).toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertThat(query("DESCRIBE " + tableName)).result().projected("Column", "Type").skippingTypesCheck().matches("VALUES ('x', 'integer')");
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN second_col row(a array(integer), b map(integer, integer), c row(field integer))");
        MetadataEntry metadata = loadMetadataEntry(1, tableLocation);
        assertThat(metadata.getConfiguration()).containsEntry("delta.columnMapping.maxColumnId", "6"); // +5 comes from second_col + second_col.a + second_col.b + second_col.c + second_col.c.field
        assertThat(metadata.getSchemaString())
                .containsPattern("(delta\\.columnMapping\\.id.*?){6}")
                .containsPattern("(delta\\.columnMapping\\.physicalName.*?){6}");

        JsonNode schema = JSON_MAPPER.readTree(metadata.getSchemaString());
        List<JsonNode> fields = ImmutableList.copyOf(schema.get("fields").iterator());
        assertThat(fields).hasSize(2);
        JsonNode nestedColumn = fields.get(1);
        List<JsonNode> rowFields = ImmutableList.copyOf(nestedColumn.get("type").get("fields").iterator());
        assertThat(rowFields).hasSize(3);

        // Drop 'x' column and verify that nested metadata and table configuration are preserved
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN x");

        MetadataEntry droppedMetadata = loadMetadataEntry(2, tableLocation);
        JsonNode droppedSchema = JSON_MAPPER.readTree(droppedMetadata.getSchemaString());
        List<JsonNode> droppedFields = ImmutableList.copyOf(droppedSchema.get("fields").iterator());
        assertThat(droppedFields).hasSize(1);
        assertThat(droppedFields.get(0)).isEqualTo(nestedColumn);

        assertThat(droppedMetadata.getConfiguration())
                .isEqualTo(metadata.getConfiguration());
        assertThat(droppedMetadata.getSchemaString())
                .containsPattern("(delta\\.columnMapping\\.id.*?){5}")
                .containsPattern("(delta\\.columnMapping\\.physicalName.*?){5}");
    }

    /**
     * @see deltalake.column_mapping_mode_id
     * @see deltalake.column_mapping_mode_name
     */
    @Test
    public void testRenameColumnWithColumnMappingMode()
            throws Exception
    {
        testRenameColumnWithColumnMappingMode("id");
        testRenameColumnWithColumnMappingMode("name");
    }

    private void testRenameColumnWithColumnMappingMode(String columnMappingMode)
            throws Exception
    {
        // The table contains 'x' column with column mapping mode
        String tableName = "test_rename_column_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/column_mapping_mode_" + columnMappingMode).toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN second_col row(a array(integer), b map(integer, integer), c row(field integer))");
        MetadataEntry metadata = loadMetadataEntry(1, tableLocation);
        assertThat(metadata.getConfiguration()).containsEntry("delta.columnMapping.maxColumnId", "6"); // +5 comes from second_col + second_col.a + second_col.b + second_col.c + second_col.c.field
        assertThat(metadata.getSchemaString())
                .containsPattern("(delta\\.columnMapping\\.id.*?){6}")
                .containsPattern("(delta\\.columnMapping\\.physicalName.*?){6}");

        JsonNode schema = JSON_MAPPER.readTree(metadata.getSchemaString());
        List<JsonNode> fields = ImmutableList.copyOf(schema.get("fields").iterator());
        assertThat(fields).hasSize(2);
        JsonNode integerColumn = fields.get(0);
        JsonNode nestedColumn = fields.get(1);
        List<JsonNode> rowFields = ImmutableList.copyOf(nestedColumn.get("type").get("fields").iterator());
        assertThat(rowFields).hasSize(3);

        // Rename 'second_col' column and verify that nested metadata are same except for 'name' field and the table configuration are preserved
        assertUpdate("ALTER TABLE " + tableName + " RENAME COLUMN second_col TO renamed_col");

        MetadataEntry renamedMetadata = loadMetadataEntry(2, tableLocation);
        JsonNode renamedSchema = JSON_MAPPER.readTree(renamedMetadata.getSchemaString());
        List<JsonNode> renamedFields = ImmutableList.copyOf(renamedSchema.get("fields").iterator());
        assertThat(renamedFields).hasSize(2);
        assertThat(renamedFields.get(0)).isEqualTo(integerColumn);
        assertThat(renamedFields.get(1)).isNotEqualTo(nestedColumn);
        JsonNode renamedColumn = ((ObjectNode) nestedColumn).put("name", "renamed_col");
        assertThat(renamedFields.get(1)).isEqualTo(renamedColumn);

        assertThat(renamedMetadata.getConfiguration())
                .isEqualTo(metadata.getConfiguration());
        assertThat(renamedMetadata.getSchemaString())
                .containsPattern("(delta\\.columnMapping\\.id.*?){6}")
                .containsPattern("(delta\\.columnMapping\\.physicalName.*?){6}");
    }

    /**
     * @see deltalake.column_mapping_mode_id
     * @see deltalake.column_mapping_mode_name
     */
    @Test
    public void testWriterAfterRenameColumnWithColumnMappingMode()
            throws Exception
    {
        testWriterAfterRenameColumnWithColumnMappingMode("id");
        testWriterAfterRenameColumnWithColumnMappingMode("name");
    }

    private void testWriterAfterRenameColumnWithColumnMappingMode(String columnMappingMode)
            throws Exception
    {
        String tableName = "test_writer_after_rename_column_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/column_mapping_mode_" + columnMappingMode).toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("INSERT INTO " + tableName + " VALUES 1", 1);
        assertUpdate("ALTER TABLE " + tableName + " RENAME COLUMN x to new_x");
        assertQuery("SELECT * FROM " + tableName, "VALUES 1");

        assertUpdate("UPDATE " + tableName + " SET new_x = 2", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES 2");

        assertUpdate("MERGE INTO " + tableName + " USING (VALUES 42) t(dummy) ON false " +
                " WHEN NOT MATCHED THEN INSERT VALUES (3)", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES 2, 3");

        assertUpdate("DELETE FROM " + tableName + " WHERE new_x = 2", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES 3");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.case_sensitive
     */
    @Test
    public void testRequiresQueryPartitionFilterWithUppercaseColumnName()
            throws Exception
    {
        String tableName = "test_require_partition_filter_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/case_sensitive").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 11), (2, 22)", 2);

        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (2, 22)");

        Session session = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "query_partition_filter_required", "true")
                .build();

        assertQuery(session, format("SELECT * FROM %s WHERE \"part\" = 11", tableName), "VALUES (1, 11)");
        assertQuery(session, format("SELECT * FROM %s WHERE \"PART\" = 11", tableName), "VALUES (1, 11)");
        assertQuery(session, format("SELECT * FROM %s WHERE \"Part\" = 11", tableName), "VALUES (1, 11)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/28970
    void testOptimizeWithUppercaseColumnName()
            throws Exception
    {
        String tableName = "test_optimize_with_uppercase_column_name_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/case_sensitive").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 11)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 22)", 1);

        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1, 11), (2, 22)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAppendOnly()
            throws Exception
    {
        String tableName = "test_append_only_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/append_only").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (2, 12)");

        assertQueryFails("UPDATE " + tableName + " SET a = a + 1", "Cannot modify rows from a table with 'delta.appendOnly' set to true");
        assertQueryFails("DELETE FROM " + tableName + " WHERE a = 1", "Cannot modify rows from a table with 'delta.appendOnly' set to true");
        assertQueryFails("DELETE FROM " + tableName, "Cannot modify rows from a table with 'delta.appendOnly' set to true");
        assertQueryFails("TRUNCATE TABLE " + tableName, "Cannot modify rows from a table with 'delta.appendOnly' set to true");
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (2, 12)");

        // Verify delta.appendOnly is preserved after DML
        assertUpdate("COMMENT ON COLUMN " + tableName + ".a IS 'test column comment'");
        assertUpdate("COMMENT ON TABLE " + tableName + " IS 'test table comment'");
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN new_col INT");
        assertThat(query("SELECT * FROM \"" + tableName + "$properties\"")).result().rows()
                .contains(new MaterializedRow(List.of("delta.appendOnly", "true")));
    }

    @Test
    public void testCreateOrReplaceTableOnAppendOnlyTableFails()
            throws Exception
    {
        String tableName = "test_append_only_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/append_only").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (2, 12)");

        // Delta Lake disallows replacing a table when 'delta.appendOnly' is set to true
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + "(a INT, c INT)", "Cannot replace a table when 'delta.appendOnly' is set to true");
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + " AS SELECT 1 as e", "Cannot replace a table when 'delta.appendOnly' is set to true");
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (2, 12)");
    }

    /**
     * @see deltalake.case_sensitive
     */
    @Test
    public void testStatisticsWithColumnCaseSensitivity()
            throws Exception
    {
        String tableName = "test_column_case_sensitivity_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/case_sensitive").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("INSERT INTO " + tableName + " VALUES (10, 1), (20, 1), (null, 1)", 3);

        List<DeltaLakeTransactionLogEntry> transactionLog = getEntriesFromJson(1, tableLocation.resolve("_delta_log").toString());
        assertThat(transactionLog).hasSize(2);
        AddFileEntry addFileEntry = transactionLog.get(1).getAdd();
        DeltaLakeFileStatistics stats = addFileEntry.getStats().orElseThrow();
        assertThat(stats.getMinValues().orElseThrow()).containsEntry("UPPER_CASE", 10);
        assertThat(stats.getMaxValues().orElseThrow()).containsEntry("UPPER_CASE", 20);
        assertThat(stats.getNullCount("UPPER_CASE").orElseThrow()).isEqualTo(1);

        assertUpdate("UPDATE " + tableName + " SET upper_case = upper_case + 10", 3);

        List<DeltaLakeTransactionLogEntry> transactionLogAfterUpdate = getEntriesFromJson(2, tableLocation.resolve("_delta_log").toString());
        assertThat(transactionLogAfterUpdate).hasSize(3);
        AddFileEntry updateAddFileEntry = transactionLogAfterUpdate.get(2).getAdd();
        DeltaLakeFileStatistics updateStats = updateAddFileEntry.getStats().orElseThrow();
        assertThat(updateStats.getMinValues().orElseThrow()).containsEntry("UPPER_CASE", 20);
        assertThat(updateStats.getMaxValues().orElseThrow()).containsEntry("UPPER_CASE", 30);
        assertThat(updateStats.getNullCount("UPPER_CASE").orElseThrow()).isEqualTo(1);

        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('upper_case', null, 2.0, 0.3333333333333333, null, 20, 30),
                ('part', null, 1.0, 0.0, null, null, null),
                (null, null, null, null, 3.0, null, null)
                """);

        assertUpdate(format("ANALYZE %s WITH(mode = 'full_refresh')", tableName), 3);

        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('upper_case', null, 2.0, 0.3333333333333333, null, 20, 30),
                ('part', null, 1.0, 0.0, null, null, null),
                (null, null, null, null, 3.0, null, null)
                """);
    }

    /**
     * @see databricks131.timestamp_ntz
     */
    @Test
    public void testDeltaTimestampNtz()
            throws Exception
    {
        testDeltaTimestampNtz(UTC);
        testDeltaTimestampNtz(jvmZone);
        // using two non-JVM zones so that we don't need to worry what Postgres system zone is
        testDeltaTimestampNtz(vilnius);
        testDeltaTimestampNtz(kathmandu);
        testDeltaTimestampNtz(TestingSession.DEFAULT_TIME_ZONE_KEY.getZoneId());
    }

    private void testDeltaTimestampNtz(ZoneId sessionZone)
            throws Exception
    {
        String tableName = "timestamp_ntz" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks131/timestamp_ntz").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        Session session = Session.builder(getSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey(sessionZone.getId()))
                .build();

        assertQuery(
                "DESCRIBE " + tableName,
                "VALUES ('x', 'timestamp(6)', '', '')");

        assertThat(query(session, "SELECT * FROM " + tableName))
                .matches(
                        """
                        VALUES
                        NULL,
                        TIMESTAMP '-9999-12-31 23:59:59.999999',
                        TIMESTAMP '-0001-01-01 00:00:00',
                        TIMESTAMP '0000-01-01 00:00:00',
                        TIMESTAMP '1582-10-05 00:00:00',
                        TIMESTAMP '1582-10-14 23:59:59.999999',
                        TIMESTAMP '2020-12-31 01:02:03.123456',
                        TIMESTAMP '9999-12-31 23:59:59.999999'
                        """);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('x', null, null, 0.125, null, null, null),
                (null, null, null, null, 8.0, null, null)
                """);

        // Verify the connector can insert into tables created by Databricks
        assertUpdate(session, "INSERT INTO " + tableName + " VALUES TIMESTAMP '2023-01-02 03:04:05.123456'", 1);
        assertQuery(session, "SELECT true FROM " + tableName + " WHERE x = TIMESTAMP '2023-01-02 03:04:05.123456'", "VALUES true");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('x', null, 1.0, 0.1111111111111111, null, '2023-01-02 03:04:05.123000', '2023-01-02 03:04:05.124000'),
                (null, null, null, null, 9.0, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTrinoCreateTableWithTimestampNtz()
            throws Exception
    {
        testTrinoCreateTableWithTimestampNtz(UTC);
        testTrinoCreateTableWithTimestampNtz(jvmZone);
        // using two non-JVM zones so that we don't need to worry what Postgres system zone is
        testTrinoCreateTableWithTimestampNtz(vilnius);
        testTrinoCreateTableWithTimestampNtz(kathmandu);
        testTrinoCreateTableWithTimestampNtz(TestingSession.DEFAULT_TIME_ZONE_KEY.getZoneId());
    }

    private void testTrinoCreateTableWithTimestampNtz(ZoneId sessionZone)
            throws Exception
    {
        testTrinoCreateTableWithTimestampNtz(
                sessionZone,
                tableName -> {
                    assertUpdate("CREATE TABLE " + tableName + "(x timestamp(6))");
                    assertUpdate("INSERT INTO " + tableName + " VALUES timestamp '2023-01-02 03:04:05.123456'", 1);
                });
    }

    @Test
    public void testTrinoCreateTableAsSelectWithTimestampNtz()
            throws Exception
    {
        testTrinoCreateTableAsSelectWithTimestampNtz(UTC);
        testTrinoCreateTableAsSelectWithTimestampNtz(jvmZone);
        // using two non-JVM zones so that we don't need to worry what Postgres system zone is
        testTrinoCreateTableAsSelectWithTimestampNtz(vilnius);
        testTrinoCreateTableAsSelectWithTimestampNtz(kathmandu);
        testTrinoCreateTableAsSelectWithTimestampNtz(TestingSession.DEFAULT_TIME_ZONE_KEY.getZoneId());
    }

    private void testTrinoCreateTableAsSelectWithTimestampNtz(ZoneId sessionZone)
            throws Exception
    {
        testTrinoCreateTableWithTimestampNtz(
                sessionZone,
                tableName -> assertUpdate("CREATE TABLE " + tableName + " AS SELECT timestamp '2023-01-02 03:04:05.123456' AS x", 1));
    }

    private void testTrinoCreateTableWithTimestampNtz(ZoneId sessionZone, Consumer<String> createTable)
            throws IOException
    {
        String tableName = "test_create_table_timestamp_ntz" + randomNameSuffix();

        Session session = Session.builder(getSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey(sessionZone.getId()))
                .build();

        createTable.accept(tableName);

        assertQuery(session, "SELECT * FROM " + tableName, "VALUES TIMESTAMP '2023-01-02 03:04:05.123456'");

        // Verify reader/writer version and features in ProtocolEntry
        String tableLocation = getTableLocation(tableName);
        List<DeltaLakeTransactionLogEntry> transactionLogs = getEntriesFromJson(0, tableLocation + "/_delta_log");
        ProtocolEntry protocolEntry = transactionLogs.get(1).getProtocol();
        assertThat(protocolEntry).isNotNull();
        assertThat(protocolEntry.minReaderVersion()).isEqualTo(3);
        assertThat(protocolEntry.minWriterVersion()).isEqualTo(7);
        assertThat(protocolEntry.readerFeatures()).hasValue(ImmutableSet.of("timestampNtz"));
        assertThat(protocolEntry.writerFeatures()).hasValue(ImmutableSet.of("timestampNtz"));

        // Insert rows and verify results
        assertUpdate(
                session,
                "INSERT INTO " + tableName + " " +
                        """
                        VALUES
                        NULL,
                        TIMESTAMP '-9999-12-31 23:59:59.999999',
                        TIMESTAMP '-0001-01-01 00:00:00',
                        TIMESTAMP '0000-01-01 00:00:00',
                        TIMESTAMP '1582-10-05 00:00:00',
                        TIMESTAMP '1582-10-14 23:59:59.999999',
                        TIMESTAMP '2020-12-31 01:02:03.123456',
                        TIMESTAMP '9999-12-31 23:59:59.999999'
                        """,
                8);

        assertThat(query(session, "SELECT * FROM " + tableName))
                .matches(
                        """
                        VALUES
                        NULL,
                        TIMESTAMP '-9999-12-31 23:59:59.999999',
                        TIMESTAMP '-0001-01-01 00:00:00',
                        TIMESTAMP '0000-01-01 00:00:00',
                        TIMESTAMP '1582-10-05 00:00:00',
                        TIMESTAMP '1582-10-14 23:59:59.999999',
                        TIMESTAMP '2020-12-31 01:02:03.123456',
                        TIMESTAMP '2023-01-02 03:04:05.123456',
                        TIMESTAMP '9999-12-31 23:59:59.999999'
                        """);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('x', null, 8.0, 0.1111111111111111, null, '2023-01-02 03:04:05.123000', '+10000-01-01 00:00:00.000000'),
                (null, null, null, null, 9.0, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTrinoTimestampNtzComplexType()
    {
        testTrinoTimestampNtzComplexType(UTC);
        testTrinoTimestampNtzComplexType(jvmZone);
        // using two non-JVM zones so that we don't need to worry what Postgres system zone is
        testTrinoTimestampNtzComplexType(vilnius);
        testTrinoTimestampNtzComplexType(kathmandu);
        testTrinoTimestampNtzComplexType(TestingSession.DEFAULT_TIME_ZONE_KEY.getZoneId());
    }

    private void testTrinoTimestampNtzComplexType(ZoneId sessionZone)
    {
        String tableName = "test_timestamp_ntz_complex_type" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + "(id int, array_col array(timestamp(6)), map_col map(timestamp(6), timestamp(6)), row_col row(child timestamp(6)))");

        Session session = Session.builder(getSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey(sessionZone.getId()))
                .build();

        assertUpdate(
                session,
                "INSERT INTO " + tableName + " " +
                        """
                        VALUES (
                         1,
                         ARRAY[TIMESTAMP '2020-12-31 01:02:03.123456'],
                         MAP(ARRAY[TIMESTAMP '2021-12-31 01:02:03.123456'], ARRAY[TIMESTAMP '2022-12-31 01:02:03.123456']),
                         ROW(TIMESTAMP '2023-12-31 01:02:03.123456')
                        )
                        """,
                1);

        assertThat(query(session, "SELECT * FROM " + tableName))
                .matches(
                        """
                        VALUES (
                         1,
                         ARRAY[TIMESTAMP '2020-12-31 01:02:03.123456'],
                         MAP(ARRAY[TIMESTAMP '2021-12-31 01:02:03.123456'], ARRAY[TIMESTAMP '2022-12-31 01:02:03.123456']),
                         CAST(ROW(TIMESTAMP '2023-12-31 01:02:03.123456') AS ROW(child timestamp(6)))
                        )
                        """);
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('id', null, 1.0, 0.0, null, 1, 1),
                ('array_col', null, null, null, null, null, null),
                ('map_col', null, null, null, null, null, null),
                ('row_col', null, null, null, null, null, null),
                (null, null, null, null, 1.0, null, null)
                """);

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see databricks131.timestamp_ntz_partition
     */
    @Test
    public void testTimestampNtzPartitioned()
            throws Exception
    {
        testTimestampNtzPartitioned(UTC);
        testTimestampNtzPartitioned(jvmZone);
        // using two non-JVM zones so that we don't need to worry what Postgres system zone is
        testTimestampNtzPartitioned(vilnius);
        testTimestampNtzPartitioned(kathmandu);
        testTimestampNtzPartitioned(TestingSession.DEFAULT_TIME_ZONE_KEY.getZoneId());
    }

    private void testTimestampNtzPartitioned(ZoneId sessionZone)
            throws Exception
    {
        String tableName = "timestamp_ntz_partition" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks131/timestamp_ntz_partition").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        Session session = Session.builder(getSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey(sessionZone.getId()))
                .build();

        assertQuery(
                "DESCRIBE " + tableName,
                "VALUES ('id', 'integer', '', ''), ('part', 'timestamp(6)', '', '')");
        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                .contains("partitioned_by = ARRAY['part']");

        assertThat(query(session, "SELECT * FROM " + tableName))
                .matches(
                        """
                            VALUES
                            (1, NULL),
                            (2, TIMESTAMP '-9999-12-31 23:59:59.999999'),
                            (3, TIMESTAMP '-0001-01-01 00:00:00'),
                            (4, TIMESTAMP '0000-01-01 00:00:00'),
                            (5, TIMESTAMP '1582-10-05 00:00:00'),
                            (6, TIMESTAMP '1582-10-14 23:59:59.999999'),
                            (7, TIMESTAMP '2020-12-31 01:02:03.123456'),
                            (8, TIMESTAMP '9999-12-31 23:59:59.999999')
                        """);
        assertQuery(session, "SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2020-12-31 01:02:03.123456'", "VALUES 7");

        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('id', null, null, 0.0, null, 1, 8),
                ('part', null, 7.0, 0.125, null, null, null),
                (null, null, null, null, 8.0, null, null)
                """);

        // Verify the connector can insert into tables created by Databricks
        assertUpdate(session, "INSERT INTO " + tableName + " VALUES (9, TIMESTAMP '2023-01-02 03:04:05.123456')", 1);
        assertQuery(session, "SELECT part FROM " + tableName + " WHERE id = 9", "VALUES TIMESTAMP '2023-01-02 03:04:05.123456'");
        assertQuery(session, "SELECT id FROM " + tableName + " WHERE part = TIMESTAMP '2023-01-02 03:04:05.123456'", "VALUES 9");
        assertQuery(
                "SHOW STATS FOR " + tableName,
                """
                VALUES
                ('id', null, 1.0, 0.0, null, 1, 9),
                ('part', null, 8.0, 0.1111111111111111, null, null, null),
                (null, null, null, null, 9.0, null, null)
                """);
        List<DeltaLakeTransactionLogEntry> transactionLogs = getEntriesFromJson(2, tableLocation.resolve("_delta_log").toString());
        assertThat(transactionLogs).hasSize(2);
        AddFileEntry addFileEntry = transactionLogs.get(1).getAdd();
        assertThat(addFileEntry).isNotNull();
        assertThat(addFileEntry.getPath()).startsWith("part=2023-01-02%2003%253A04%253A05.123456/");
        assertThat(addFileEntry.getPartitionValues()).containsExactly(Map.entry("part", "2023-01-02 03:04:05.123456"));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAddTimestampNtzColumn()
            throws Exception
    {
        String tableName = "test_add_timestamp_ntz_column" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + "(id INT)");
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN ts timestamp(6)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, TIMESTAMP '2023-01-02 03:04:05.123456')", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, TIMESTAMP '2023-01-02 03:04:05.123456')");

        String tableLocation = getTableLocation(tableName);
        List<DeltaLakeTransactionLogEntry> transactionLogsByCreateTable = getEntriesFromJson(0, tableLocation + "/_delta_log");
        ProtocolEntry protocolEntryByCreateTable = transactionLogsByCreateTable.get(1).getProtocol();
        assertThat(protocolEntryByCreateTable).isNotNull();
        assertThat(protocolEntryByCreateTable.minReaderVersion()).isEqualTo(1);
        assertThat(protocolEntryByCreateTable.minWriterVersion()).isEqualTo(2);
        assertThat(protocolEntryByCreateTable.readerFeatures()).isEmpty();
        assertThat(protocolEntryByCreateTable.writerFeatures()).isEmpty();

        List<DeltaLakeTransactionLogEntry> transactionLogsByAddColumn = getEntriesFromJson(1, tableLocation + "/_delta_log");
        ProtocolEntry protocolEntryByAddColumn = transactionLogsByAddColumn.get(1).getProtocol();
        assertThat(protocolEntryByAddColumn).isNotNull();
        assertThat(protocolEntryByAddColumn.minReaderVersion()).isEqualTo(3);
        assertThat(protocolEntryByAddColumn.minWriterVersion()).isEqualTo(7);
        assertThat(protocolEntryByAddColumn.readerFeatures()).hasValue(ImmutableSet.of("timestampNtz"));
        assertThat(protocolEntryByAddColumn.writerFeatures()).hasValue(ImmutableSet.of("timestampNtz", "appendOnly", "invariants"));

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see databricks122.identity_columns
     */
    @Test
    public void testIdentityColumns()
            throws Exception
    {
        String tableName = "test_identity_columns_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks122/identity_columns").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        List<DeltaLakeTransactionLogEntry> transactionLog = getEntriesFromJson(0, tableLocation.resolve("_delta_log").toString());
        assertThat(transactionLog).hasSize(3);
        MetadataEntry metadataEntry = transactionLog.get(2).getMetaData();
        assertThat(getColumnsMetadata(metadataEntry).get("b"))
                .containsExactly(
                        entry("delta.identity.start", 1),
                        entry("delta.identity.step", 1),
                        entry("delta.identity.allowExplicitInsert", false));

        // Verify metadata operations preserve delta.identity.* column properties
        assertUpdate("COMMENT ON COLUMN " + tableName + ".b IS 'test column comment'");

        List<DeltaLakeTransactionLogEntry> transactionLogAfterComment = getEntriesFromJson(1, tableLocation.resolve("_delta_log").toString());
        assertThat(transactionLogAfterComment).hasSize(3);
        MetadataEntry commentMetadataEntry = transactionLogAfterComment.get(2).getMetaData();
        assertThat(getColumnsMetadata(commentMetadataEntry).get("b"))
                .containsExactly(
                        entry("comment", "test column comment"),
                        entry("delta.identity.start", 1),
                        entry("delta.identity.step", 1),
                        entry("delta.identity.allowExplicitInsert", false));

        assertUpdate("COMMENT ON TABLE " + tableName + " IS 'test table comment'");
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN c INT");

        MetadataEntry addColumnMetadataEntry = loadMetadataEntry(3, tableLocation);
        assertThat(addColumnMetadataEntry.getDescription()).isEqualTo("test table comment");
        assertThat(getColumnsMetadata(addColumnMetadataEntry).get("b"))
                .containsExactly(
                        entry("comment", "test column comment"),
                        entry("delta.identity.start", 1),
                        entry("delta.identity.step", 1),
                        entry("delta.identity.allowExplicitInsert", false));
        // The fixture table has no data files; this only verifies vacuum accepts the identity-column protocol version
        assertUpdate("CALL system.vacuum(CURRENT_SCHEMA, '%s', '7d')".formatted(tableName));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testPartitionFilterOnColumnNamedAfterPartitionPhysicalName()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_partition_filter_renamed_physical_name", "(x int, p int) WITH (column_mapping_mode = 'name', partitioned_by = ARRAY['p'])")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (42, 1)", 1);

            // A table that enabled column mapping later keeps its column names as physical names
            JsonNode partitionField = JSON_MAPPER.readTree(loadMetadataEntry(0, tableLocation).getSchemaString()).get("fields").get(1);
            String physicalName = partitionField.get("metadata").get("delta.columnMapping.physicalName").asString();
            for (String logFile : List.of("00000000000000000000.json", "00000000000000000001.json")) {
                Path logPath = tableLocation.resolve("_delta_log").resolve(logFile);
                Files.writeString(logPath, Files.readString(logPath).replace(physicalName, "p"));
                // Hadoop's local file system fails the read when the log no longer matches its checksum file
                Files.delete(logPath.resolveSibling("." + logFile + ".crc"));
            }
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));

            // After the renames, the regular column p shares its name with the physical name of the partition column p_old
            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN p TO p_old");
            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN x TO p");
            assertThat(query("SELECT p, p_old FROM " + table.getName() + " WHERE p + 0 = 42")).matches("VALUES (42, 1)");
        }
    }

    @Test
    void testInsertAfterCaseOnlyRenameOfPartitionColumn()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_insert_case_only_rename_partition", "(x int, p int) WITH (column_mapping_mode = 'name', partitioned_by = ARRAY['p'])")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1)", 1);

            // A table that enabled column mapping later keeps its column names, here an upper case P, as physical names
            String physicalName = (String) getColumnsMetadata(loadMetadataEntry(0, tableLocation)).get("p").get("delta.columnMapping.physicalName");
            for (String logFile : List.of("00000000000000000000.json", "00000000000000000001.json")) {
                Path logPath = tableLocation.resolve("_delta_log").resolve(logFile);
                String log = Files.readString(logPath)
                        .replace(physicalName, "P")
                        .replace("\\\"name\\\":\\\"p\\\"", "\\\"name\\\":\\\"P\\\"")
                        .replace("\"partitionColumns\":[\"p\"]", "\"partitionColumns\":[\"P\"]");
                Files.writeString(logPath, log);
                // Hadoop's local file system fails the read when the log no longer matches its checksum file
                Files.delete(logPath.resolveSibling("." + logFile + ".crc"));
            }
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertThat(query("TABLE " + table.getName())).matches("VALUES (1, 1)");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 2)", 1);
            assertThat(getAddedFiles(2, tableLocation)).extracting(AddFileEntry::getPartitionValues).containsExactly(Map.of("P", "2"));

            // Trino rejects renaming P straight to p, so go through a temporary name to make the name differ from the physical name only in case
            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN p TO tmp");
            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN tmp TO p");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 3)", 1);
            assertThat(getAddedFiles(5, tableLocation)).extracting(AddFileEntry::getPartitionValues).containsExactly(Map.of("P", "3"));
            assertThat(query("SELECT x, p FROM " + table.getName())).matches("VALUES (1, 1), (2, 2), (3, 3)");
            assertThat(query("SELECT x FROM " + table.getName() + " WHERE p = 3")).matches("VALUES 3");
        }
    }

    @Test
    public void testDropAndRenameColumnReferencedByCheckConstraint()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_check_constraint_column_dependency_",
                "(a INT, b INT, c INT, \"e.f\" INT, \"g`h\" INT) WITH (column_mapping_mode = 'name')")) {
            String tableName = table.getName();
            appendCheckConstraints(
                    tableName,
                    ImmutableMap.of(
                            "delta.constraints.bispositive", "B > 0",
                            "delta.constraints.specialcharacters", "`e.f` > 0 AND `g``h` > 0"));

            assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN b", "Cannot drop column 'b' referenced by CHECK constraint 'bispositive'");
            assertQueryFails("ALTER TABLE " + tableName + " RENAME COLUMN b TO renamed", "Cannot rename column 'b' referenced by CHECK constraint 'bispositive'");
            assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN \"e.f\"", "Cannot drop column 'e.f' referenced by CHECK constraint 'specialcharacters'");
            assertQueryFails("ALTER TABLE " + tableName + " RENAME COLUMN \"g`h\" TO renamed", "Cannot rename column 'g`h' referenced by CHECK constraint 'specialcharacters'");

            assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN c");
            assertUpdate("ALTER TABLE " + tableName + " RENAME COLUMN a TO renamed");
        }
    }

    @Test
    public void testMergeWithCheckConstraint()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_merge_check_constraint_",
                "(a INT, b INT) WITH (column_mapping_mode = 'name')")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10)", 1);
            appendCheckConstraints(tableName, ImmutableMap.of("delta.constraints.a_positive", "a > 0"));

            // SET expressions read the values from before the update
            assertUpdate("MERGE INTO " + tableName + " t USING (VALUES 1) s(x) ON t.a = s.x WHEN MATCHED THEN UPDATE SET a = t.a + 1, b = t.a", 1);
            assertQuery("SELECT * FROM " + tableName, "VALUES (2, 1)");
        }
    }

    @Test
    public void testUpdateWithCheckConstraint()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_update_check_constraint_",
                "(a INT, b INT) WITH (column_mapping_mode = 'name')")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10)", 1);
            appendCheckConstraints(tableName, ImmutableMap.of("delta.constraints.a_positive", "a > 0"));

            // SET expressions read the values from before the update
            assertUpdate("UPDATE " + tableName + " SET a = a + 1, b = a", 1);
            assertQuery("SELECT * FROM " + tableName, "VALUES (2, 1)");

            assertQueryFails("UPDATE " + tableName + " SET a = a - 2", "\\QCheck constraint violation: (\"a\" > 0)");
            assertQuery("SELECT * FROM " + tableName, "VALUES (2, 1)");
        }
    }

    @Test
    public void testUnsupportedCheckConstraintDmlAndDdl()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_unsupported_check_constraint_dml_",
                "(a INT, b INT, c INT) WITH (column_mapping_mode = 'name')")) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, -1, 10), (2, -2, 20)", 2);
            appendCheckConstraints(tableName, ImmutableMap.of("delta.constraints.abs_check", "a = abs(b)"));

            assertQueryFails("INSERT INTO " + tableName + " VALUES (3, -3, 30)", "Failed to convert Delta check constraints to Trino expression");
            assertQueryFails("UPDATE " + tableName + " SET c = 99 WHERE a = 1", "Failed to convert Delta check constraints to Trino expression");
            assertQueryFails(
                    "MERGE INTO " + tableName + " t USING (VALUES (1, -1, 99)) s(a, b, c) ON t.a = s.a WHEN MATCHED THEN UPDATE SET c = s.c",
                    "Failed to convert Delta check constraints to Trino expression");

            // DELETE, ADD COLUMN, and COMMENT statements remain supported
            assertUpdate("DELETE FROM " + tableName + " WHERE a = 1", 1);
            assertQuery("SELECT * FROM " + tableName, "VALUES (2, -2, 20)");
            assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN d INT");
            assertUpdate("COMMENT ON COLUMN " + tableName + ".c IS 'column comment'");
            assertUpdate("COMMENT ON TABLE " + tableName + " IS 'table comment'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("c integer COMMENT 'column comment'")
                    .contains("COMMENT 'table comment'");
            assertQueryFails("INSERT INTO " + tableName + " VALUES (3, -3, 30, 40)", "Failed to convert Delta check constraints to Trino expression");
        }

        try (TestTable table = newTrinoTable(
                "test_unsupported_check_constraint_ddl_",
                "(a INT, b VARCHAR, c INT) WITH (column_mapping_mode = 'name')")) {
            String tableName = table.getName();
            appendCheckConstraints(tableName, ImmutableMap.of("delta.constraints.test_constraint", "b RLIKE '^[a-z]+$'"));

            assertQueryFails(
                    "ALTER TABLE " + tableName + " DROP COLUMN c",
                    "Cannot drop column 'c' because the columns referenced by CHECK constraint 'test_constraint' cannot be determined");
            assertQueryFails(
                    "ALTER TABLE " + tableName + " RENAME COLUMN c TO renamed",
                    "Cannot rename column 'c' because the columns referenced by CHECK constraint 'test_constraint' cannot be determined");
        }
    }

    @Test
    public void testCommentOnUppercaseNotNullColumnPreservesNotNull()
            throws Exception
    {
        String tableName = "test_comment_uppercase_not_null_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/case_sensitive").toURI()).toPath(), tableLocation);

        // Make only the uppercase physical column non-nullable in the transaction log
        Path transactionLog = tableLocation.resolve("_delta_log/00000000000000000000.json");
        String originalLog = Files.readString(transactionLog);
        String nonNullableLog = originalLog.replace(
                "\\\"name\\\":\\\"UPPER_CASE\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":true",
                "\\\"name\\\":\\\"UPPER_CASE\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":false");
        assertThat(nonNullableLog).isNotEqualTo(originalLog);
        Files.writeString(transactionLog, nonNullableLog);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        try {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("upper_case integer NOT NULL");

            assertUpdate("COMMENT ON COLUMN %s.upper_case IS 'uppercase column comment'".formatted(tableName));
            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("upper_case integer NOT NULL COMMENT 'uppercase column comment'");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    private void appendCheckConstraints(String tableName, Map<String, String> constraints)
            throws IOException
    {
        // Callers must create tables with column_mapping_mode = 'name' so the protocol writer version already supports CHECK constraints
        Path tableLocation = Path.of(getTableLocation(tableName).replace("file://", ""));
        Path deltaLogDir = tableLocation.resolve("_delta_log");
        long latestVersion = -1;
        try (var stream = Files.list(deltaLogDir)) {
            for (Path file : stream.toList()) {
                String name = file.getFileName().toString();
                if (name.endsWith(".json")) {
                    latestVersion = Math.max(latestVersion, Long.parseLong(name.substring(0, name.length() - ".json".length())));
                }
            }
        }
        MetadataEntry metadataEntry = loadLatestMetadataEntry(latestVersion, tableLocation);
        Map<String, String> configuration = ImmutableMap.<String, String>builder()
                .putAll(metadataEntry.getConfiguration())
                .putAll(constraints)
                .buildOrThrow();
        Map<String, Object> metadataJson = ImmutableMap.<String, Object>builder()
                .put("id", metadataEntry.getId())
                .put("format", ImmutableMap.of("provider", "parquet", "options", ImmutableMap.of()))
                .put("schemaString", metadataEntry.getSchemaString())
                .put("partitionColumns", metadataEntry.getOriginalPartitionColumns())
                .put("configuration", configuration)
                .put("createdTime", metadataEntry.getCreatedTime())
                .buildOrThrow();
        Path nextLog = deltaLogDir.resolve("%020d.json".formatted(latestVersion + 1));
        Files.writeString(nextLog, JSON_MAPPER.writeValueAsString(ImmutableMap.of("metaData", metadataJson)) + "\n");
        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(tableName));
    }

    private static MetadataEntry loadLatestMetadataEntry(long latestVersion, Path tableLocation)
            throws IOException
    {
        for (long version = latestVersion; version >= 0; version--) {
            List<MetadataEntry> metadataEntries = getEntriesFromJson(version, tableLocation.resolve("_delta_log").toString()).stream()
                    .map(DeltaLakeTransactionLogEntry::getMetaData)
                    .filter(Objects::nonNull)
                    .toList();
            if (!metadataEntries.isEmpty()) {
                return metadataEntries.getLast();
            }
        }
        throw new AssertionError("No metaData entry found up to version " + latestVersion + " in " + tableLocation);
    }

    /**
     * @see databricks122.identity_columns
     * @see deltalake.table_feature_identity_column
     */
    @Test
    public void testWritesToTableWithIdentityColumnFails()
            throws Exception
    {
        testWritesToTableFails("databricks122/identity_columns", "Writing to tables with identity columns is not supported");
        testWritesToTableFails("deltalake/table_feature_identity_column", "Writing to tables with identity columns is not supported");
    }

    /**
     * @see deltalake.table_feature_generated_column
     */
    @Test
    public void testWritesToTableWithGeneratedColumnFails()
            throws Exception
    {
        testWritesToTableFails("deltalake/table_feature_generated_column", "Writing to tables with generated columns is not supported");
    }

    /**
     * @see deltalake.table_feature_generated_column
     */
    @Test
    public void testRenameAndDropColumnWithGeneratedColumnFails()
            throws Exception
    {
        String tableName = "test_generated_column_ddl_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/table_feature_generated_column").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertQueryFails("ALTER TABLE " + tableName + " RENAME COLUMN a TO renamed", "Cannot rename column in table with generated columns");
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN a", "Cannot drop column from table with generated columns");
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 2), (2, 4)");
    }

    /**
     * @see deltalake.invariants
     */
    @Test
    public void testColumnInvariantsAfterProtocolUpgrade()
            throws Exception
    {
        String tableName = "test_column_invariants_after_protocol_upgrade_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/invariants").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN ts timestamp(6)");
        ProtocolEntry protocolEntry = getEntriesFromJson(2, tableLocation.resolve("_delta_log").toString()).get(1).getProtocol();
        assertThat(protocolEntry.minWriterVersion()).isEqualTo(7);
        assertThat(protocolEntry.writerFeatures()).hasValueSatisfying(features -> assertThat(features).contains("invariants"));

        assertQueryFails("INSERT INTO " + tableName + " VALUES (3, NULL)", "\\QCheck constraint violation: (\"dummy\" < 3)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, NULL)", 1);
        assertQuery("SELECT dummy FROM " + tableName, "VALUES 1, 2");
    }

    private void testWritesToTableFails(String resourcePath, String expectedMessage)
            throws Exception
    {
        String tableName = "test_writes_fail_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource(resourcePath).toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Disallowing all statements just in case though some statements may be unrelated to identity or generated columns
        assertQueryFails("INSERT INTO " + tableName + " VALUES (4, 4)", expectedMessage);
        assertQueryFails("UPDATE " + tableName + " SET a = 3", expectedMessage);
        assertQueryFails("DELETE FROM " + tableName, expectedMessage);
        assertQueryFails("MERGE INTO " + tableName + " t USING " + tableName + " s ON (t.a = s.a) WHEN MATCHED THEN UPDATE SET a = 1", expectedMessage);
        assertQueryFails("ALTER TABLE " + tableName + " EXECUTE optimize", expectedMessage);
    }

    @Test
    public void testIdentityColumnTableFeature()
            throws Exception
    {
        String tableName = "test_identity_columns_table_feature_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks133/identity_columns_table_feature").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // The feature is supported, but the table has no identity columns
        assertUpdate("INSERT INTO " + tableName + " VALUES (4, 4)", 1);
        assertUpdate("UPDATE " + tableName + " SET a = 3", 1);
        assertUpdate("MERGE INTO " + tableName + " t USING " + tableName + " s ON (t.a = s.a) WHEN MATCHED THEN UPDATE SET a = 1", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 4)");
        assertUpdate("DELETE FROM " + tableName, 1);
        assertUpdate("CREATE OR REPLACE TABLE " + tableName + " (a int, b int)");
        assertUpdate("CREATE OR REPLACE TABLE " + tableName + " AS SELECT 1 a, 2 b", 1);
    }

    /**
     * @see deltalake.generated_columns_table_feature
     */
    @Test
    public void testGeneratedColumnsTableFeature()
            throws Exception
    {
        String tableName = "test_generated_columns_table_feature_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/generated_columns_table_feature").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // The feature is supported, but the table has no generated columns
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10)", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10)");
        assertUpdate("ALTER TABLE " + tableName + " ALTER COLUMN b DROP NOT NULL");
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, NULL)", 1);

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.allow_column_defaults
     */
    @Test
    public void testAllowColumnDefaults()
    {
        assertQuery("SELECT * FROM allow_column_defaults", "VALUES (1, 16)");

        // TODO (https://github.com/trinodb/trino/issues/22413) Add support for allowColumnDefaults writer feature
        assertQueryFails("INSERT INTO allow_column_defaults VALUES (2, 32)", "\\QUnsupported writer features: [allowColumnDefaults]");
        assertQueryFails("INSERT INTO allow_column_defaults (a) VALUES (2)", "\\QUnsupported writer features: [allowColumnDefaults]");
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/32756
    void testDeletionVectorsWithAddedColumn()
    {
        for (ColumnMappingMode mode : List.of(ColumnMappingMode.ID, ColumnMappingMode.NAME, ColumnMappingMode.NONE)) {
            testDeletionVectorsWithAddedColumn(mode);
        }
    }

    private void testDeletionVectorsWithAddedColumn(ColumnMappingMode mode)
    {
        try (TestTable table = newTrinoTable(
                "test_deletion_vectors_added_column",
                "(id int, v int) WITH (deletion_vectors_enabled = true, column_mapping_mode = '" + mode + "')")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10), (2, 20), (3, 30)", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 2", 1);

            // The existing data file does not contain the added column
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN c varchar");

            assertThat(query("SELECT id, c, v FROM " + table.getName()))
                    .matches("VALUES (1, CAST(NULL AS varchar), 10), (3, NULL, 30)");
            assertThat(query("SELECT c FROM " + table.getName()))
                    .matches("VALUES CAST(NULL AS varchar), NULL");
        }
    }

    @Test
    public void testDeletionVectorsEnabledCreateTable()
            throws Exception
    {
        testDeletionVectorsEnabledCreateTable("(x int) WITH (deletion_vectors_enabled = true)");
        testDeletionVectorsEnabledCreateTable("WITH (deletion_vectors_enabled = true) AS SELECT 1 x");
    }

    private void testDeletionVectorsEnabledCreateTable(String tableDefinition)
            throws Exception
    {
        try (TestTable table = newTrinoTable("deletion_vectors", tableDefinition)) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("deletion_vectors_enabled = true");

            String tableLocation = getTableLocation(table.getName());
            List<DeltaLakeTransactionLogEntry> transactionLogs = getEntriesFromJson(0, tableLocation + "/_delta_log");
            assertThat(transactionLogs.get(1).getProtocol())
                    .isEqualTo(new ProtocolEntry(3, 7, Optional.of(Set.of("deletionVectors")), Optional.of(Set.of("deletionVectors"))));

            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2, 3", 2);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);

            assertThat(fileNamesIn(new URI(tableLocation).getPath(), false))
                    .anyMatch(path -> path.matches(".*/deletion_vector_.*.bin"));

            // TODO Allow disabling deletion_vectors_enabled table property. Delta Lake allows the operation.
            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES deletion_vectors_enabled = false",
                    "The following properties cannot be updated: deletion_vectors_enabled");
        }
    }

    @Test
    public void testDeletionVectorsDisabledCreateTable()
            throws Exception
    {
        testDeletionVectorsDisabledCreateTable("(x int) WITH (deletion_vectors_enabled = false)");
        testDeletionVectorsDisabledCreateTable("WITH (deletion_vectors_enabled = false) AS SELECT 1 x");
    }

    private void testDeletionVectorsDisabledCreateTable(String tableDefinition)
            throws Exception
    {
        try (TestTable table = newTrinoTable("deletion_vectors", tableDefinition)) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .doesNotContain("deletion_vectors_enabled");

            String tableLocation = getTableLocation(table.getName());
            List<DeltaLakeTransactionLogEntry> transactionLogs = getEntriesFromJson(0, tableLocation + "/_delta_log");
            assertThat(transactionLogs.get(1).getProtocol())
                    .isEqualTo(new ProtocolEntry(1, 2, Optional.empty(), Optional.empty()));

            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2, 3", 2);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);

            assertThat(fileNamesIn(new URI(tableLocation).getPath(), false))
                    .noneSatisfy(path -> assertThat(path).matches(".*/deletion_vector_.*.bin"));

            // TODO Allow enabling deletion_vectors_enabled table property. Delta Lake allows the operation.
            assertQueryFails(
                    "ALTER TABLE " + table.getName() + " SET PROPERTIES deletion_vectors_enabled = true",
                    "The following properties cannot be updated: deletion_vectors_enabled");
        }
    }

    @Test
    void testDeletionVectorsEnabledWriteCheckpoint()
            throws Exception
    {
        testDeletionVectorsEnabledWriteCheckpoint("(x int) WITH (deletion_vectors_enabled = true, checkpoint_interval = 2)");
        testDeletionVectorsEnabledWriteCheckpoint("WITH (deletion_vectors_enabled = true, checkpoint_interval = 2) AS SELECT 1 x");
    }

    private void testDeletionVectorsEnabledWriteCheckpoint(String tableDefinition)
            throws Exception
    {
        try (TestTable table = newTrinoTable("deletion_vectors", tableDefinition)) {
            String tableLocation = getTableLocation(table.getName());
            List<DeltaLakeTransactionLogEntry> transactionLogs = getEntriesFromJson(0, tableLocation + "/_delta_log");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2, 3", 2);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);

            assertThat(fileNamesIn(new URI(tableLocation).getPath(), false))
                    .anyMatch(path -> path.matches(".*/deletion_vector_.*.bin"));

            assertThat(query("SELECT * FROM " + table.getName() + " WHERE x > 1"))
                    .matches("VALUES 3");

            Location checkpointLocation = Location.of(new URI(tableLocation).getPath() + "/_delta_log").appendPath("%020d.checkpoint.parquet".formatted(2));
            assertThat(fileNamesIn(new URI(tableLocation).getPath() + "/_delta_log", false))
                    .anyMatch(path -> path.equals(checkpointLocation.toString()));

            // Ensure the system can read the checkpoint correctly by reading all transaction logs from it,
            // and verify that the written checkpoint is well-formed
            TrinoInputFile checkpoint = FILE_SYSTEM.newInputFile(checkpointLocation);
            CheckpointEntryIterator checkpointEntryIterator = new CheckpointEntryIterator(
                    checkpoint,
                    SESSION,
                    checkpoint.length(),
                    new CheckpointSchemaManager(TESTING_TYPE_MANAGER),
                    TESTING_TYPE_MANAGER,
                    Set.of(CheckpointEntryIterator.EntryType.values()),
                    transactionLogs.stream().map(DeltaLakeTransactionLogEntry::getMetaData).filter(Objects::nonNull).findFirst(),
                    Optional.of(transactionLogs.get(1).getProtocol()),
                    new FileFormatDataSourceStats(),
                    ParquetReaderOptions.defaultOptions(),
                    true,
                    new DeltaLakeConfig().getDomainCompactionThreshold(),
                    TupleDomain.all(),
                    Optional.of(alwaysTrue()));
            while (checkpointEntryIterator.hasNext()) {
                checkpointEntryIterator.next();
            }
        }
    }

    /**
     * @see databricks122.deletion_vectors
     */
    @Test
    public void testDeletionVectors()
            throws Exception
    {
        String tableName = "deletion_vectors" + randomNameSuffix();

        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks122/deletion_vectors").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                .contains("deletion_vectors_enabled = true");

        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11)");

        assertUpdate("INSERT INTO " + tableName + " VALUES (3, 31), (3, 32)", 2);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (3, 31), (3, 32)");

        assertUpdate("DELETE FROM " + tableName + " WHERE a = 3 AND b = 31", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (3, 32)");

        assertUpdate("UPDATE " + tableName + " SET a = -3 WHERE b = 32", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (-3, 32)");

        assertUpdate("UPDATE " + tableName + " SET a = -3 WHERE b = 32", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11), (-3, 32)");

        assertUpdate("MERGE INTO " + tableName + " t " +
                "USING (SELECT * FROM (VALUES 1)) AS s(a) " +
                "ON (t.a = s.a) " +
                "WHEN MATCHED THEN UPDATE SET b = -11", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, -11), (-3, 32)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDeletionVectorsAllRows()
            throws Exception
    {
        String tableName = "deletion_vectors" + randomNameSuffix();

        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks122/deletion_vectors").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        assertUpdate("DELETE FROM " + tableName + " WHERE a != 999", 1);

        // 'remove' entry should have the same deletion vector as the previous operation when deleting all rows
        DeletionVectorEntry deletionVector = getEntriesFromJson(2, tableLocation + "/_delta_log").get(2).getAdd().getDeletionVector().orElseThrow();
        assertThat(getEntriesFromJson(3, tableLocation + "/_delta_log").get(1).getRemove().deletionVector().orElseThrow())
                .isEqualTo(deletionVector);

        assertUpdate("INSERT INTO " + tableName + " VALUES (3, 31), (3, 32)", 2);
        assertUpdate("DELETE FROM " + tableName + " WHERE a != 999", 2);
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10), (2, 20)", 2);
        assertUpdate("UPDATE " + tableName + " SET a = a + 10", 2);
        assertQuery("SELECT * FROM " + tableName, "VALUES (11, 10), (12, 20)");

        assertUpdate("MERGE INTO " + tableName + " t " +
                "USING (SELECT * FROM (VALUES 11, 12)) AS s(a) " +
                "ON (t.a = s.a) " +
                "WHEN MATCHED AND t.a = 11 THEN UPDATE SET b = 100 " +
                "WHEN MATCHED AND t.a = 12 THEN DELETE", 2);
        assertQuery("SELECT * FROM " + tableName, "VALUES (11, 100)");

        assertUpdate("TRUNCATE TABLE " + tableName);
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDeletionVectorsLargeDelete()
            throws Exception
    {
        String tableName = "deletion_vectors" + randomNameSuffix();

        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks122/deletion_vectors_empty").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        assertUpdate("INSERT INTO " + tableName + " SELECT orderkey, custkey FROM tpch.tiny.orders", 15000);
        assertUpdate("DELETE FROM " + tableName + " WHERE a != 1", 14999);

        assertThat(query("SELECT * FROM " + tableName))
                .matches("SELECT CAST(orderkey AS integer), CAST(custkey AS integer) FROM tpch.tiny.orders WHERE orderkey = 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDeletionVectorsCheckPoint()
            throws Exception
    {
        String tableName = "deletion_vectors" + randomNameSuffix();

        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks122/deletion_vectors_empty").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        for (int i = 0; i < 9; i++) {
            assertUpdate("INSERT INTO " + tableName + " VALUES (" + i + ", " + i + ")", 1);
        }

        assertThat(tableLocation.resolve("_delta_log/00000000000000000010.checkpoint.parquet")).doesNotExist();
        assertUpdate("DELETE FROM " + tableName + " WHERE a != 1", 8);
        assertThat(tableLocation.resolve("_delta_log/00000000000000000010.checkpoint.parquet")).exists();

        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 1)");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.deletion_vectors_disabled
     * @see deltalake.deletion_vectors_unset
     * @see deltalake.deletion_vectors_disabled_checkpoint
     */
    @Test
    public void testDeletionVectorsReadWithPropertyDisabled()
            throws Exception
    {
        testDeletionVectorsReadWithPropertyDisabled("deltalake/deletion_vectors_disabled", "VALUES (1, 10), (3, 10), (4, 10), (6, 20)");
        testDeletionVectorsReadWithPropertyDisabled("deltalake/deletion_vectors_unset", "VALUES (1, 10), (3, 10), (4, 10), (6, 20)");
        testDeletionVectorsReadWithPropertyDisabled("deltalake/deletion_vectors_disabled_checkpoint", "VALUES (1, 10), (3, 10), (4, 10), (6, 20), (7, 20)");
    }

    private void testDeletionVectorsReadWithPropertyDisabled(String resourceName, String expectedRows)
            throws Exception
    {
        String tableName = "deletion_vectors_disabled_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource(resourceName).toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                .doesNotContain("deletion_vectors_enabled");
        assertQuery("SELECT * FROM " + tableName, expectedRows);
        assertQuery("SELECT * FROM " + tableName + " WHERE part = 20", "SELECT * FROM (" + expectedRows + ") t(id, part) WHERE part = 20");

        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN extra int");
        assertQuery("SELECT * FROM " + tableName, "SELECT id, part, NULL FROM (" + expectedRows + ") t(id, part)");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.deletion_vectors_disabled
     */
    @Test
    public void testDeletionVectorsVacuumWithPropertyDisabled()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        String tableName = "deletion_vectors_disabled_vacuum_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/deletion_vectors_disabled").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        Path deletionVector;
        try (Stream<Path> files = Files.list(tableLocation)) {
            deletionVector = files.filter(file -> file.getFileName().toString().startsWith("deletion_vector_")).collect(onlyElement());
        }
        Files.setLastModifiedTime(deletionVector, FileTime.from(Instant.now().minus(1, HOURS)));
        assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "', retention => '10m')");
        assertThat(deletionVector).exists();
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (3, 10), (4, 10), (6, 20)");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.deletion_vectors_disabled
     * @see deltalake.deletion_vectors_unset
     */
    @Test
    public void testDeletionVectorsDmlWithPropertyDisabled()
            throws Exception
    {
        testDeletionVectorsDmlWithPropertyDisabled("deltalake/deletion_vectors_disabled");
        testDeletionVectorsDmlWithPropertyDisabled("deltalake/deletion_vectors_unset");
    }

    private void testDeletionVectorsDmlWithPropertyDisabled(String resourceName)
            throws Exception
    {
        String tableName = "deletion_vectors_disabled_dml_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource(resourceName).toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (3, 10), (4, 10), (6, 20)");

        // existing deletion vector rows stay deleted and the remove entry carries the old deletion vector
        assertUpdate("DELETE FROM " + tableName + " WHERE id = 3", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (4, 10), (6, 20)");
        List<String> deleteLog = Files.readAllLines(tableLocation.resolve("_delta_log/00000000000000000004.json"));
        assertThat(deleteLog.stream().filter(line -> line.startsWith("{\"remove\"")).collect(onlyElement()))
                .contains("\"deletionVector\"");
        assertThat(deleteLog.stream().filter(line -> line.startsWith("{\"add\"")).collect(onlyElement()))
                .doesNotContain("\"deletionVector\"");

        assertUpdate("UPDATE " + tableName + " SET id = 60 WHERE id = 6", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (4, 10), (60, 20)");
        List<String> updateLog = Files.readAllLines(tableLocation.resolve("_delta_log/00000000000000000005.json"));
        assertThat(updateLog.stream().filter(line -> line.startsWith("{\"remove\"")).collect(onlyElement()))
                .contains("\"deletionVector\"");
        assertThat(updateLog.stream().filter(line -> line.startsWith("{\"add\"")).collect(onlyElement()))
                .doesNotContain("\"deletionVector\"");

        assertUpdate("MERGE INTO " + tableName + " t USING (VALUES 4) AS s(id) ON t.id = s.id WHEN MATCHED THEN DELETE", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (60, 20)");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.deletion_vectors_disabled_cdf
     */
    @Test
    public void testDeletionVectorsChangeDataFeedWithPropertyDisabled()
            throws Exception
    {
        String tableName = "deletion_vectors_disabled_cdf_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/deletion_vectors_disabled_cdf").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (3, 10), (4, 10), (6, 20)");

        assertUpdate("DELETE FROM " + tableName + " WHERE id = 3", 1);
        assertUpdate("UPDATE " + tableName + " SET id = 60 WHERE id = 6", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (4, 10), (60, 20)");
        // rows already deleted by the existing deletion vector produce no change data feed entries
        assertQuery(
                "SELECT id, part, _change_type, _commit_version FROM TABLE(system.table_changes(CURRENT_SCHEMA, '" + tableName + "', 3))",
                "VALUES (3, 10, 'delete', 4), (6, 20, 'update_preimage', 5), (60, 20, 'update_postimage', 5)");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.deletion_vectors_disabled_checkpoint
     */
    @Test
    public void testDeletionVectorsCheckpointWithPropertyDisabled()
            throws Exception
    {
        String tableName = "deletion_vectors_disabled_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/deletion_vectors_disabled_checkpoint").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (3, 10), (4, 10), (6, 20), (7, 20)");

        assertUpdate("DELETE FROM " + tableName + " WHERE id = 3", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (8, 20)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (9, 20)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (10, 20)", 1);
        assertThat(tableLocation.resolve("_delta_log/00000000000000000008.checkpoint.parquet")).exists();

        // the checkpoint written by Trino keeps the deletion vector of the untouched part=20 file
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (4, 10), (6, 20), (7, 20), (8, 20), (9, 20), (10, 20)");
        assertQuery("SELECT * FROM " + tableName + " WHERE part = 20", "VALUES (6, 20), (7, 20), (8, 20), (9, 20), (10, 20)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDeletionVectorsRandomPrefix()
            throws Exception
    {
        String tableName = "deletion_vectors_random_prefix" + randomNameSuffix();

        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/deletion_vector_random_prefix").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10), (2, 20), (3, 30)", 3);
        assertBinaryDataFiles(tableLocation, getAddedFiles(1, tableLocation));
        assertUpdate("DELETE FROM " + tableName + " WHERE a = 1", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (2, 20), (3, 30)");

        assertThat(fileNamesIn(new URI(tableLocation.toString()).getPath(), true))
                .anyMatch(path -> path.matches(tableLocation + "/[a-zA-Z0-9_]{3}/deletion_vector_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}.bin"));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testDeletionVectorsRepeat()
    {
        try (TestTable table = newTrinoTable("test_dv", "(x int) WITH (deletion_vectors_enabled = true)", List.of("1", "2", "3"))) {
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES 3");
        }
    }

    @Test
    void testOptimizeWithDeletionVectors()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_optimize_dv", "(x int) WITH (deletion_vectors_enabled = true)")) {
            String transactionLogDir = getTableLocation(table.getName()) + "/_delta_log";
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2", 2);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 3, 4", 2);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            DeletionVectorEntry deletionVector = getEntriesFromJson(3, transactionLogDir).stream()
                    .filter(entry -> entry.getAdd() != null)
                    .map(entry -> entry.getAdd().getDeletionVector().orElseThrow())
                    .collect(onlyElement());

            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE optimize");

            assertThat(getEntriesFromJson(4, transactionLogDir))
                    .filteredOn(entry -> entry.getRemove() != null)
                    .extracting(entry -> entry.getRemove().deletionVector())
                    .containsExactlyInAnyOrder(Optional.of(deletionVector), Optional.empty());
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES 2, 3, 4");
        }
    }

    @Test
    void testMetadataDeleteWithDeletionVectors()
    {
        try (TestTable table = newTrinoTable("test_metadata_delete_dv", "(x int) WITH (deletion_vectors_enabled = true)", List.of("1", "2", "3", "4", "5"))) {
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x IN (1, 2)", 2);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 3", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 6, 7", 2);

            assertUpdate("DELETE FROM " + table.getName(), 4);
            assertQueryReturnsEmptyResult("SELECT * FROM " + table.getName());
        }
    }

    @Test
    void testMetadataDeleteWithDeletionVectorsAfterCheckpoint()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_metadata_delete_dv_checkpoint", "(x int) WITH (deletion_vectors_enabled = true, checkpoint_interval = 2)")) {
            Path tableLocation = Path.of(getTableLocation(table.getName()).replace("file://", ""));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertThat(getEntriesFromJson(2, tableLocation.resolve("_delta_log").toString()))
                    .filteredOn(entry -> entry.getAdd() != null)
                    .anySatisfy(entry -> assertThat(entry.getAdd().getDeletionVector()).isPresent());
            assertThat(tableLocation.resolve("_delta_log/00000000000000000002.checkpoint.parquet")).exists();
            assertThat(JSON_MAPPER.readTree(Files.readString(tableLocation.resolve("_delta_log/_last_checkpoint"))).get("version").asLong())
                    .isEqualTo(2);

            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(table.getName()));
            assertUpdate("DELETE FROM " + table.getName(), 2);
            assertQueryReturnsEmptyResult("SELECT * FROM " + table.getName());
        }
    }

    @Test
    void testMetadataDeleteWithDeletionVectorsWithoutDataChange()
            throws Exception
    {
        String tableName = "test_metadata_delete_dv_without_data_change_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        Path transactionLog = copyDeletionVectorsTable(tableLocation);
        String transactionLogContents = Files.readString(transactionLog);
        String existingAddFile = "\"dataChange\":true," + DELETION_VECTOR_TABLE_STATISTICS;
        assertThat(transactionLogContents).contains(existingAddFile);
        Files.writeString(transactionLog, transactionLogContents.replace(existingAddFile, "\"dataChange\":false," + DELETION_VECTOR_TABLE_STATISTICS));

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertUpdate("DELETE FROM " + tableName, 1);
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testMetadataDeleteWithDeletionVectorsWithoutTightBounds()
            throws Exception
    {
        String tableName = "test_metadata_delete_dv_without_tight_bounds_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        Path transactionLog = copyDeletionVectorsTable(tableLocation);
        String transactionLogContents = Files.readString(transactionLog);
        assertThat(transactionLogContents).contains(DELETION_VECTOR_TABLE_STATISTICS);
        String statisticsWithoutTightBounds = DELETION_VECTOR_TABLE_STATISTICS.replace(",\\\"tightBounds\\\":false", "");
        Files.writeString(transactionLog, transactionLogContents.replace(DELETION_VECTOR_TABLE_STATISTICS, statisticsWithoutTightBounds));

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertUpdate("DELETE FROM " + tableName);
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testMetadataDeleteWithDeletionVectorsAfterAnalyze()
            throws Exception
    {
        String tableName = "test_metadata_delete_dv_analyze_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        Path transactionLog = copyDeletionVectorsTable(tableLocation);
        String transactionLogContents = Files.readString(transactionLog);
        assertThat(transactionLogContents).contains(DELETION_VECTOR_TABLE_STATISTICS);
        // Remove column statistics so ANALYZE exercises the path for missing file statistics.
        Files.writeString(transactionLog, transactionLogContents.replace(DELETION_VECTOR_TABLE_STATISTICS, "\"stats\":\"{\\\"numRecords\\\":2,\\\"tightBounds\\\":false}\""));

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertUpdate("ANALYZE %s WITH(mode = 'full_refresh')".formatted(tableName), 1);
        assertUpdate("DELETE FROM " + tableName, 1);
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testMetadataDeleteWithDeletionVectorsAfterLegacyAnalyze()
            throws Exception
    {
        String tableName = "test_metadata_delete_dv_legacy_analyze_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        Path transactionLog = copyDeletionVectorsTable(tableLocation);
        String transactionLogContents = Files.readString(transactionLog);
        String existingAddFile = "\"dataChange\":true," + DELETION_VECTOR_TABLE_STATISTICS;
        assertThat(transactionLogContents).contains(existingAddFile);
        // Simulate an older ANALYZE that wrote a logical row count without tightBounds.
        String logicalStats = DELETION_VECTOR_TABLE_STATISTICS
                .replace("\\\"numRecords\\\":2", "\\\"numRecords\\\":1")
                .replace(",\\\"tightBounds\\\":false", "");
        Files.writeString(transactionLog, transactionLogContents.replace(existingAddFile, "\"dataChange\":false," + logicalStats));

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertUpdate("DELETE FROM " + tableName);
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
        assertUpdate("DROP TABLE " + tableName);
    }

    private static Path copyDeletionVectorsTable(Path tableLocation)
            throws Exception
    {
        copyDirectoryContents(new File(Resources.getResource("databricks122/deletion_vectors").toURI()).toPath(), tableLocation);
        return tableLocation.resolve("_delta_log/00000000000000000002.json");
    }

    @Test
    void testDeletionVectorsRepeatWithSpecialCharsPartition()
    {
        try (TestTable table = newTrinoTable("test_dv", "(x bigint, y varchar) WITH (deletion_vectors_enabled = true, partitioned_by = ARRAY['y'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'white spaces'), (2, 'white spaces'), (3, 'white spaces')", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (bigint '3', varchar 'white spaces')");
        }
    }

    @Test
    void testDeletionVectorsPages()
            throws Exception
    {
        testDeletionVectorsPages(true);
        testDeletionVectorsPages(false);
    }

    private void testDeletionVectorsPages(boolean parquetUseColumnIndex)
            throws Exception
    {
        String tableName = "deletion_vectors_pages" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/deletion_vector_pages").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        Session session = Session.builder(getSession())
                .setCatalogSessionProperty("delta", "parquet_use_column_index", Boolean.toString(parquetUseColumnIndex))
                .build();

        assertQueryReturnsEmptyResult(session, "SELECT * FROM " + tableName + " WHERE id = 20001");
        assertThat(query(session, "SELECT * FROM " + tableName + " WHERE id = 99999")).matches("VALUES 99999");

        assertThat(query(session, "SELECT id, _change_type, _commit_version FROM TABLE(system.table_changes('tpch', '" + tableName + "')) WHERE id = 20001"))
                .matches("VALUES (20001, VARCHAR 'insert', BIGINT '1'), (20001, VARCHAR 'update_preimage', BIGINT '2')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/31252
    public void testCheckpointWithDeletionVectorWrittenBeforeRemove()
            throws Exception
    {
        String tableName = "deletion_vectors_checkpoint" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        // The commit at version 2 adds a deletion vector to a file and removes the version of that file which has no deletion vector, in that order
        copyDirectoryContents(new File(Resources.getResource("deltalake/deletion_vector_pages").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        assertThat(computeScalar("SELECT count(*) FROM " + tableName)).isEqualTo(20001L);

        // Commit up to the default checkpoint interval of 10 so that Trino writes a checkpoint
        for (int i = 0; i < 8; i++) {
            assertUpdate("INSERT INTO " + tableName + " VALUES -1", 1);
        }
        assertThat(tableLocation.resolve("_delta_log/00000000000000000010.checkpoint.parquet")).exists();

        assertThat(computeScalar("SELECT count(*) FROM " + tableName)).isEqualTo(20009L);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testVacuumKeepsDeletionVectorOfRecentSnapshot()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        try (TestTable table = newTrinoTable("test_vacuum_dv_recent_snapshot", "(x int) WITH (deletion_vectors_enabled = true)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);
            Set<String> firstDeletionVectors = deletionVectorFiles(dataAndDeletionVectorFiles(table.getName()));
            assertThat(firstDeletionVectors).hasSize(1);

            // The first deletion vector file ages past the retention while the versions that still read it do not
            MILLISECONDS.sleep(2_100);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 10", 1);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 3", 1);
            assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "', retention => '2s')");

            assertThat(dataAndDeletionVectorFiles(table.getName())).containsAll(firstDeletionVectors);
            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF 3")).matches("VALUES 1, 3, 10");
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES 1, 10");
        }
    }

    @Test
    public void testVacuumKeepsDeletionVectorOfOptimizedFile()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        try (TestTable table = newTrinoTable("test_vacuum_dv_optimized_file", "(x int) WITH (deletion_vectors_enabled = true)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);
            Set<String> deletionVectors = deletionVectorFiles(dataAndDeletionVectorFiles(table.getName()));
            assertThat(deletionVectors).hasSize(1);

            // The deletion vector file ages past the retention while the versions that still read it do not
            MILLISECONDS.sleep(2_100);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 10", 1);
            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE optimize");
            assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "', retention => '2s')");

            assertThat(dataAndDeletionVectorFiles(table.getName())).containsAll(deletionVectors);
            assertThat(query("SELECT * FROM " + table.getName() + " FOR VERSION AS OF 3")).matches("VALUES 1, 3, 10");
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES 1, 3, 10");
        }
    }

    @Test
    public void testVacuumKeepsSparkDeletionVector()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        String tableName = "test_vacuum_spark_dv_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks122/deletion_vectors").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        Path deletionVector = tableLocation.resolve("deletion_vector_a52eda8c-0a57-4636-814b-9c165388f7ca.bin");
        Files.setLastModifiedTime(deletionVector, FileTime.from(Instant.now().minus(1, HOURS)));
        assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "', retention => '10m')");

        assertThat(deletionVector).exists();
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testVacuumRemovesUnreferencedDeletionVectors()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        try (TestTable table = newTrinoTable("test_vacuum_unreferenced_dv", "(x int) WITH (deletion_vectors_enabled = true)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);
            Set<String> activeFiles = dataAndDeletionVectorFiles(table.getName());

            Path tablePath = Path.of(new URI(getTableLocation(table.getName())));
            Instant expired = Instant.now().minus(1, HOURS);
            Path expiredDeletionVector = createDeletionVectorFile(tablePath, expired);
            Path expiredPrefixedDeletionVector = createDeletionVectorFile(tablePath.resolve("ab"), expired);
            Path recentDeletionVector = createDeletionVectorFile(tablePath, Instant.now());
            Path recentPrefixedDeletionVector = createDeletionVectorFile(tablePath.resolve("cd"), Instant.now());
            assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "', retention => '10m')");

            assertThat(expiredDeletionVector).doesNotExist();
            assertThat(expiredPrefixedDeletionVector).doesNotExist();
            assertThat(recentDeletionVector).exists();
            assertThat(recentPrefixedDeletionVector).exists();
            assertThat(dataAndDeletionVectorFiles(table.getName())).containsAll(activeFiles);
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES 1, 3");
        }
    }

    @Test
    public void testVacuumSkipsHiddenPaths()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        try (TestTable table = newTrinoTable("test_vacuum_hidden_paths", "(x int, _part int) WITH (partitioned_by = ARRAY['_part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1)", 1);

            Path tablePath = Path.of(new URI(getTableLocation(table.getName())));
            Instant expired = Instant.now().minus(1, HOURS);
            Path streamingCheckpoint = createFile(tablePath.resolve("_checkpoints/offsets"), "0", expired);
            Path hiddenFile = createFile(tablePath, ".hidden", expired);
            Path hiddenFileInPartition = createFile(tablePath.resolve("_part=1"), ".hidden", expired);
            Path changeDataFile = createFile(tablePath.resolve("_change_data"), "cdc.parquet", expired);
            Path indexFile = createFile(tablePath.resolve("_delta_index"), "index.parquet", expired);
            Path unreferencedFileInPartition = createFile(tablePath.resolve("_part=1"), "unreferenced.parquet", expired);
            assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(CURRENT_SCHEMA, '" + table.getName() + "', '10m')");

            assertThat(streamingCheckpoint).exists();
            assertThat(hiddenFile).exists();
            assertThat(hiddenFileInPartition).exists();
            assertThat(changeDataFile).doesNotExist();
            assertThat(indexFile).doesNotExist();
            assertThat(unreferencedFileInPartition).doesNotExist();
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES (1, 1)");
        }
    }

    @Test
    public void testVacuumEscapedPartitionColumn()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        try (TestTable table = newTrinoTable("test_vacuum_escaped_partition", "(x int, \"_p:q\" int) WITH (partitioned_by = ARRAY['_p:q'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1)", 1);

            Path tablePath = Path.of(new URI(getTableLocation(table.getName())));
            Path unreferencedFile = createFile(tablePath.resolve("_p%3Aq=1"), "unreferenced.parquet", Instant.now().minus(1, HOURS));
            assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "', retention => '10m')");

            assertThat(unreferencedFile).doesNotExist();
            assertThat(query("SELECT * FROM " + table.getName())).matches("VALUES (1, 1)");
        }
    }

    @Test
    public void testVacuumHonorsTableDeletedFileRetention()
            throws Exception
    {
        Session sessionWithShortRetentionUnlocked = Session.builder(getSession())
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "vacuum_min_retention", "0s")
                .build();

        String tableName = "test_vacuum_table_retention_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks122/deletion_vectors").toURI()).toPath(), tableLocation);
        Path firstCommit = tableLocation.resolve("_delta_log/00000000000000000000.json");
        String configuration = "\"configuration\":{\"delta.enableDeletionVectors\":\"true\"";
        assertThat(Files.readString(firstCommit)).contains(configuration);
        Files.writeString(firstCommit, Files.readString(firstCommit).replace(configuration, configuration + ",\"delta.deletedFileRetentionDuration\":\"interval 30 days\""));
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertQueryFails(
                sessionWithShortRetentionUnlocked,
                "CALL system.vacuum(CURRENT_SCHEMA, '" + tableName + "', '7d')",
                "\\QRetention specified (7.00d) is shorter than the table's delta.deletedFileRetentionDuration property (30.00d)");
        assertUpdate(sessionWithShortRetentionUnlocked, "CALL system.vacuum(CURRENT_SCHEMA, '" + tableName + "', '30d')");
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 11)");

        assertUpdate("DROP TABLE " + tableName);
    }

    private static Path createDeletionVectorFile(Path directory, Instant lastModified)
            throws IOException
    {
        return createFile(directory, "deletion_vector_" + randomUUID() + ".bin", lastModified);
    }

    private static Path createFile(Path directory, String name, Instant lastModified)
            throws IOException
    {
        Files.createDirectories(directory);
        Path file = directory.resolve(name);
        Files.write(file, new byte[0]);
        Files.setLastModifiedTime(file, FileTime.from(lastModified));
        return file;
    }

    private Set<String> dataAndDeletionVectorFiles(String tableName)
            throws Exception
    {
        Path tablePath = Path.of(new URI(getTableLocation(tableName)));
        try (Stream<Path> walk = Files.walk(tablePath)) {
            return walk
                    .filter(Files::isRegularFile)
                    .filter(path -> !path.toString().contains("/_delta_log/"))
                    .filter(path -> !path.getFileName().toString().startsWith("."))
                    .map(Path::toString)
                    .collect(toImmutableSet());
        }
    }

    private static Set<String> deletionVectorFiles(Set<String> files)
    {
        return files.stream()
                .filter(path -> path.matches(".*deletion_vector_[0-9a-f-]+\\.bin"))
                .collect(toImmutableSet());
    }

    @Test // regression test for https://github.com/trinodb/trino/issues/28885
    public void testDeleteFromLargeParquetFile()
            throws Exception
    {
        String tableName = "delete_from_large_parquet_file_" + randomNameSuffix();

        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/large_parquet_file").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));

        assertThat(query("SELECT count(*) FROM " + tableName + " WHERE data = 5"))
                .matches("VALUES BIGINT '5000'");

        assertUpdate("DELETE FROM " + tableName + " WHERE data = 5", 5000);

        assertThat(query("SELECT count(*) FROM " + tableName + " WHERE data = 5"))
                .matches("VALUES BIGINT '0'");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.liquid_clustering
     */
    @Test
    public void testLiquidClustering()
    {
        assertQuery("SELECT * FROM liquid_clustering", "VALUES ('test 1', 2024, 1), ('test 2', 2024, 2)");
        assertQuery("SELECT data FROM liquid_clustering WHERE year = 2024 AND month = 1", "VALUES 'test 1'");
        assertQuery("SELECT data FROM liquid_clustering WHERE year = 2024 AND month = 2", "VALUES 'test 2'");

        assertQueryReturnsEmptyResult("SELECT * FROM liquid_clustering FOR VERSION AS OF 0");
        assertQuery("SELECT * FROM liquid_clustering FOR VERSION AS OF 1", "VALUES ('test 1', 2024, 1)");
        assertQuery("SELECT * FROM liquid_clustering FOR VERSION AS OF 2", "VALUES ('test 1', 2024, 1), ('test 2', 2024, 2)");
        assertQuery("SELECT * FROM liquid_clustering FOR VERSION AS OF 3", "VALUES ('test 1', 2024, 1), ('test 2', 2024, 2)");

        assertQueryFails("INSERT INTO liquid_clustering VALUES ('test 3', 2024, 3)", "Unsupported writer features: .*");
        assertQueryFails("CREATE OR REPLACE TABLE liquid_clustering (data varchar, year int, month int)", "Unsupported writer features: .*");
        assertQueryFails("CREATE OR REPLACE TABLE liquid_clustering AS SELECT 'test 3' data, 2024 year, 3 month", "Unsupported writer features: .*");
        assertQuery("SELECT * FROM liquid_clustering", "VALUES ('test 1', 2024, 1), ('test 2', 2024, 2)");
    }

    @Test
    public void testAnalyzeWithUnsupportedWriterFeatures()
            throws Exception
    {
        String tableName = "test_analyze_unsupported_writer_features_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/liquid_clustering").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // All files have statistics, so ANALYZE does not commit to the transaction log, and succeeds
        assertUpdate("ANALYZE " + tableName, 2);

        String missingStatsTableName = "test_analyze_unsupported_writer_features_missing_stats_" + randomNameSuffix();
        Path missingStatsTableLocation = catalogDir.resolve(missingStatsTableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/liquid_clustering").toURI()).toPath(), missingStatsTableLocation);
        Path lastCommit = missingStatsTableLocation.resolve("_delta_log/00000000000000000003.json");
        // Strip stats of last commit so ANALYZE will fail
        Files.writeString(lastCommit, Files.readString(lastCommit).replaceFirst("\"stats\":\"\\{.*?\\}\",", ""));
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(missingStatsTableName, missingStatsTableLocation.toUri()));

        assertQueryFails("ANALYZE " + missingStatsTableName, "Unsupported writer features: .*");
        assertThat(missingStatsTableLocation.resolve("_delta_log/00000000000000000004.json")).doesNotExist();
    }

    /**
     * @see deltalake.liquid_clustering_multi_column
     */
    @Test
    public void testLiquidClusteringMultiColumn()
    {
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column", "VALUES 300");
        assertQuery(
                "SELECT year, count(*) FROM liquid_clustering_multi_column GROUP BY year ORDER BY year",
                "VALUES (2021, 100), (2022, 100), (2023, 100)");

        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column WHERE year = 2022", "VALUES 100");
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column WHERE year IN (2021, 2023)", "VALUES 200");
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column WHERE year = 2022 AND month = 3", "VALUES 9");
        assertQuery("SELECT DISTINCT data FROM liquid_clustering_multi_column WHERE year = 2022 AND month = 3", "VALUES 'row 2022-3'");
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column WHERE month = 1", "VALUES 27");

        assertQueryReturnsEmptyResult("SELECT * FROM liquid_clustering_multi_column FOR VERSION AS OF 0");
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column FOR VERSION AS OF 1", "VALUES 100");
        assertQuery("SELECT DISTINCT year FROM liquid_clustering_multi_column FOR VERSION AS OF 1", "VALUES 2021");
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column FOR VERSION AS OF 2", "VALUES 100");
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column FOR VERSION AS OF 3", "VALUES 200");
        assertQuery("SELECT count(*) FROM liquid_clustering_multi_column FOR VERSION AS OF 4", "VALUES 300");
    }

    /**
     * @see deltalake.uniform_hudi
     */
    @Test
    public void testUniFormHudi()
    {
        assertQuery("SELECT * FROM uniform_hudi", "VALUES (123)");
        assertQueryFails("INSERT INTO uniform_hudi VALUES (456)", "\\QUnsupported universal formats: [hudi]");
        assertQueryFails("CALL system.vacuum(CURRENT_SCHEMA, 'uniform_hudi', '7d')", "\\QUnsupported universal formats: [hudi]");
        assertQueryFails("DROP TABLE uniform_hudi", "\\QUnsupported universal formats: [hudi]");
    }

    /**
     * @see databricks133.uniform_iceberg_v1
     */
    @Test
    public void testUniFormIcebergV1()
    {
        assertQuery("SELECT * FROM uniform_iceberg_v1", "VALUES (1, 'test data')");
        assertQueryFails("INSERT INTO uniform_iceberg_v1 VALUES (2, 'new data')", "\\QUnsupported universal formats: [iceberg]");
        assertQueryFails("DROP TABLE uniform_iceberg_v1", "\\QUnsupported universal formats: [iceberg]");
    }

    /**
     * @see databricks143.uniform_iceberg_v2
     */
    @Test
    public void testUniFormIcebergV2()
    {
        assertQuery("SELECT * FROM uniform_iceberg_v2", "VALUES (1, 'test data')");
        assertQueryFails("INSERT INTO uniform_iceberg_v2 VALUES (2, 'new data')", "\\QUnsupported universal formats: [iceberg]");
        assertQueryFails("CREATE OR REPLACE TABLE uniform_iceberg_v2 (a int, b varchar)", "\\QUnsupported universal formats: [iceberg]");
        assertQueryFails("CREATE OR REPLACE TABLE uniform_iceberg_v2 AS SELECT 2 a, 'new data' b", "\\QUnsupported universal formats: [iceberg]");
        assertQuery("SELECT * FROM uniform_iceberg_v2", "VALUES (1, 'test data')");
        assertQueryFails("DROP TABLE uniform_iceberg_v2", "\\QUnsupported universal formats: [iceberg]");
    }

    /**
     * @see databricks153.variant
     */
    @Test
    public void testVariant()
    {
        assertThat(query("DESCRIBE variant")).result().projected("Column", "Type")
                .skippingTypesCheck()
                .matches("VALUES " +
                        "('col_int', 'integer')," +
                        "('simple_variant', 'variant')," +
                        "('array_variant', 'array(variant)')," +
                        "('map_variant', 'map(varchar, variant)')," +
                        "('struct_variant', 'row(\"x\" variant)')," +
                        "('col_string', 'varchar')");

        assertThat(query("SELECT col_int, simple_variant, array_variant[1], map_variant['key1'], struct_variant.x, col_string FROM variant"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        (1, CAST(JSON '{"col":1}' AS VARIANT), CAST(JSON '{"array":2}' AS VARIANT), CAST(JSON '{"map":3}' AS VARIANT), CAST(JSON '{"struct":4}' AS VARIANT), 'test data'),
                        (2, CAST(JSON '{"col":null}' AS VARIANT), CAST(JSON '{"array":null}' AS VARIANT), CAST(JSON '{"map":null}' AS VARIANT), CAST(JSON '{"struct":null}' AS VARIANT), 'test null data'),
                        (3, NULL, NULL, NULL, NULL, 'test null'),
                        (4, CAST(1 AS VARIANT), CAST(2 AS VARIANT), CAST(3 AS VARIANT), CAST(4 AS VARIANT), 'test without fields')
                        """);
    }

    /**
     * @see databricks154.test_variant_null
     */
    @Test
    public void testVariantNull()
            throws Exception
    {
        String tableName = "test_variant_null_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks154/test_variant_null").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT id FROM " + tableName + " WHERE variant_is_null(x)"))
                .matches("VALUES 3");
        assertThat(query("SELECT id FROM " + tableName + " WHERE x IS NULL"))
                .matches("VALUES 4");
        assertThat(query("SELECT id FROM " + tableName + " WHERE x = CAST(JSON '{\"a\":2}' AS VARIANT)"))
                .matches("VALUES 2");

        // The table uses the preview feature, which must not be replaced when writing
        assertUpdate("INSERT INTO " + tableName + " VALUES (6, CAST(JSON 'null' AS VARIANT), MAP(ARRAY['key1'], ARRAY[CAST(JSON 'null' AS VARIANT)])), (7, NULL, NULL)", 2);
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN z variant");
        ProtocolEntry protocolEntry = getEntriesFromJson(3, tableLocation.resolve("_delta_log").toString()).get(1).getProtocol();
        assertThat(protocolEntry.readerFeatures()).hasValue(ImmutableSet.of("deletionVectors", "variantType-preview"));
        assertThat(protocolEntry.writerFeatures()).hasValue(ImmutableSet.of("deletionVectors", "variantType-preview"));

        assertThat(query("TABLE " + tableName))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        (1, CAST(JSON '{"a":1}' AS VARIANT), MAP(ARRAY['key1'], ARRAY[NULL]), NULL),
                        (2, CAST(JSON '{"a":2}' AS VARIANT), MAP(ARRAY['key1'], ARRAY[CAST(JSON '{"key":"value"}' AS VARIANT)]), NULL),
                        (3, CAST(JSON 'null' AS VARIANT), NULL, NULL),
                        (4, NULL, NULL, NULL),
                        (5, CAST(JSON '{"a":5}' AS VARIANT), NULL, NULL),
                        (6, CAST(JSON 'null' AS VARIANT), MAP(ARRAY['key1'], ARRAY[CAST(JSON 'null' AS VARIANT)]), NULL),
                        (7, NULL, NULL, NULL)
                        """);

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see databricks154.variant_read_after_optimization
     */
    @Test
    public void testVariantReadAfterOptimization()
            throws Exception
    {
        String tableName = "test_variant_read_after_optimization_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks154/variant_read_after_optimization").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // works with the version before executing optimization
        assertThat(query("SELECT CAST(col_variant AS JSON) FROM " + tableName + " FOR VERSION AS OF 1"))
                .matches(
                        """
                        VALUES
                        JSON '["a","b","c"]',
                        JSON '[1,"a",true,null]',
                        JSON '{"a":1,"b":2}',
                        JSON '{"a":[1,2],"b":{"x":true}}',
                        JSON '[{"x":1},{"y":"z"}]'
                        """);

        // after optimization,
        // all rows of variant column read successfully
        assertThat(query("SELECT CAST(col_variant AS JSON) FROM " + tableName))
                .matches(
                        """
                        VALUES
                        JSON '["a","b","c"]',
                        JSON '[1,"a",true,null]',
                        JSON '{"a":1,"b":2}',
                        JSON '{"a":[1,2],"b":{"x":true}}',
                        JSON '[{"x":1},{"y":"z"}]',
                        JSON '{"nested":[{"x":1},2,null]}',
                        JSON '{"deep":{"deeper_a":{"value":"va"}}}',
                        JSON '{"deep":{"deeper_a":{"value":"vaa"},"deeper_b":{"value":"vbb"}}}',
                        JSON '{"deep":{"deeper_c":{"value":"vc"}}}'
                        """);
        assertThat(query("SELECT id, CAST(col_variant['deep']['deeper_a']['value'] AS VARCHAR) FROM " + tableName + " WHERE id >= 7"))
                .matches("VALUES (7, VARCHAR 'va'), (8, 'vaa'), (9, NULL)");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see databricks153.variant_types
     */
    @Test
    public void testVariantTypes()
    {
        assertThat(query("TABLE variant_types"))
                .matches(
                        """
                        VALUES (
                        CAST(true AS VARIANT),
                        CAST(1 AS VARIANT),
                        CAST(REAL '0.2' AS VARIANT),
                        CAST(DOUBLE '0.3' AS VARIANT),
                        CAST(DECIMAL '0.4' AS VARIANT),
                        CAST('test data' AS VARIANT),
                        CAST(X'65683F' AS VARIANT),
                        CAST(DATE '2021-02-03' AS VARIANT),
                        CAST(TIMESTAMP '2001-08-22 01:02:03.321000 UTC' AS VARIANT),
                        CAST(TIMESTAMP '2021-01-02 12:34:56.123456' AS VARIANT),
                        CAST(ARRAY[1] AS VARIANT),
                        CAST(MAP(ARRAY['key1', 'key2'], ARRAY[1, 2]) AS VARIANT),
                        CAST(CAST(ROW(1) AS ROW(x integer)) AS VARIANT))
                        """);
    }

    @Test
    void testWriteVariant()
            throws Exception
    {
        testWriteVariant(ColumnMappingMode.NONE);
        testWriteVariant(ColumnMappingMode.ID);
        testWriteVariant(ColumnMappingMode.NAME);
    }

    private void testWriteVariant(ColumnMappingMode columnMappingMode)
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_write_variant_",
                "(id integer, v variant, a array(variant), m map(varchar, variant), r row(x variant, y integer)) " +
                        "WITH (column_mapping_mode = '" + columnMappingMode + "', checkpoint_interval = 3)")) {
            String logDirectory = getTableLocation(table.getName()) + "/_delta_log";

            ProtocolEntry protocolEntry = getEntriesFromJson(0, logDirectory).get(1).getProtocol();
            Set<String> expectedFeatures = columnMappingMode == ColumnMappingMode.NONE ? ImmutableSet.of("variantType") : ImmutableSet.of("variantType", "columnMapping");
            assertThat(protocolEntry).isEqualTo(new ProtocolEntry(3, 7, Optional.of(expectedFeatures), Optional.of(expectedFeatures)));

            assertUpdate(
                    "INSERT INTO " + table.getName() + " VALUES " +
                            """
                            (1, CAST(JSON '{"a":1}' AS VARIANT), ARRAY[CAST(1 AS VARIANT), NULL, CAST(JSON 'null' AS VARIANT)], MAP(ARRAY['k', 'n'], ARRAY[CAST('x' AS VARIANT), NULL]), ROW(CAST(true AS VARIANT), 10)),
                            (2, CAST(JSON 'null' AS VARIANT), ARRAY[], MAP(), ROW(NULL, 20)),
                            (3, NULL, NULL, NULL, NULL)
                            """,
                    3);

            // The null count of the variant column excludes variant nulls
            DeltaLakeFileStatistics statistics = getEntriesFromJson(1, logDirectory).get(1).getAdd().getStats().orElseThrow();
            MetadataEntry metadataEntry = getEntriesFromJson(0, logDirectory).get(2).getMetaData();
            List<String> physicalNames = extractSchema(metadataEntry, protocolEntry, TESTING_TYPE_MANAGER).stream()
                    .map(DeltaLakeColumnMetadata::physicalName)
                    .collect(toImmutableList());
            assertThat(statistics.getNullCount()).hasValue(ImmutableMap.of(physicalNames.get(0), 0, physicalNames.get(1), 1));
            assertThat(statistics.getMinValues()).hasValue(ImmutableMap.of(physicalNames.get(0), 1));
            assertThat(statistics.getMaxValues()).hasValue(ImmutableMap.of(physicalNames.get(0), 3));

            assertUpdate("UPDATE " + table.getName() + " SET v = CAST(ARRAY[id] AS VARIANT) WHERE v IS NULL", 1);
            assertUpdate(
                    "MERGE INTO " + table.getName() + " t USING (VALUES (2, CAST('merged' AS VARIANT)), (4, CAST('inserted' AS VARIANT))) s(id, v) ON t.id = s.id " +
                            "WHEN MATCHED THEN UPDATE SET v = s.v, r = ROW(s.v, 21) " +
                            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                    2);
            assertThat(Path.of(URI.create(logDirectory)).resolve("00000000000000000003.checkpoint.parquet")).exists();

            @Language("SQL") String expected =
                    """
                    VALUES
                    (1, CAST(JSON '{"a":1}' AS VARIANT), ARRAY[CAST(1 AS VARIANT), NULL, CAST(JSON 'null' AS VARIANT)], MAP(ARRAY['k', 'n'], ARRAY[CAST('x' AS VARIANT), NULL]), ROW(CAST(true AS VARIANT), 10)),
                    (2, CAST('merged' AS VARIANT), ARRAY[], MAP(), ROW(CAST('merged' AS VARIANT), 21)),
                    (3, CAST(ARRAY[3] AS VARIANT), NULL, NULL, NULL),
                    (4, CAST('inserted' AS VARIANT), NULL, NULL, NULL)
                    """;
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertThat(query("TABLE " + table.getName())).skippingTypesCheck().matches(expected);
            assertThat(query("SELECT id, r.x FROM " + table.getName() + " WHERE r.x IS NOT NULL")).matches("VALUES (1, CAST(true AS VARIANT)), (2, CAST('merged' AS VARIANT))");

            assertQueryFails("ANALYZE " + table.getName() + " WITH (columns = ARRAY['a', 'm', 'r'])", "\\QInvalid columns specified for analysis: [a, m, r]\\E");
            assertUpdate("ANALYZE " + table.getName());
            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE optimize");
            assertThat(query("TABLE " + table.getName())).skippingTypesCheck().matches(expected);

            assertUpdate("DELETE FROM " + table.getName() + " WHERE v = CAST('merged' AS VARIANT)", 1);
            assertThat(query("SELECT id FROM " + table.getName())).matches("VALUES 1, 3, 4");
        }
    }

    @Test
    void testWriteVariantTypes()
    {
        @Language("SQL") String values =
                """
                VALUES
                CAST(NULL AS VARIANT),
                CAST(JSON 'null' AS VARIANT),
                CAST(true AS VARIANT),
                CAST(TINYINT '1' AS VARIANT),
                CAST(SMALLINT '1' AS VARIANT),
                CAST(INTEGER '1' AS VARIANT),
                CAST(BIGINT '1' AS VARIANT),
                CAST(REAL '1.0' AS VARIANT),
                CAST(DOUBLE '1.0' AS VARIANT),
                CAST(DECIMAL '1.23' AS VARIANT),
                CAST('hello' AS VARIANT),
                CAST(X'000102f0feff' AS VARIANT),
                CAST(DATE '2021-07-24' AS VARIANT),
                CAST(TIMESTAMP '2021-07-24 03:43:57.987654' AS VARIANT),
                CAST(TIMESTAMP '2021-07-24 04:43:57.987654 UTC' AS VARIANT),
                CAST(ARRAY['uno', 'dos'] AS VARIANT),
                CAST(MAP(ARRAY['a', 'b'], ARRAY[1, 2]) AS VARIANT),
                CAST(CAST(ROW(42, 'x') AS ROW(id integer, vc varchar)) AS VARIANT)
                """;
        try (TestTable table = newTrinoTable("test_write_variant_types_", "AS SELECT * FROM (" + values + ") t(v)")) {
            assertThat(query("TABLE " + table.getName())).matches(values);
        }
    }

    @Test
    void testVariantChangeDataFeed()
    {
        try (TestTable table = newTrinoTable("test_variant_change_data_feed_", "(id integer, v variant) WITH (change_data_feed_enabled = true, deletion_vectors_enabled = true)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, CAST('one' AS VARIANT)), (2, NULL)", 2);
            assertUpdate("UPDATE " + table.getName() + " SET v = CAST('two' AS VARIANT) WHERE id = 2", 1);
            assertThat(query("TABLE " + table.getName()))
                    .matches("VALUES (1, CAST('one' AS VARIANT)), (2, CAST('two' AS VARIANT))");
            assertThat(query("SELECT id, v, _change_type FROM TABLE(system.table_changes(CURRENT_SCHEMA, '" + table.getName() + "', 1))"))
                    .matches("VALUES (2, NULL, VARCHAR 'update_preimage'), (2, CAST('two' AS VARIANT), 'update_postimage')");
        }
    }

    @Test
    void testAddVariantColumn()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_add_variant_column_", "AS SELECT 1 id")) {
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN r row(v variant)");
            assertThat(getEntriesFromJson(1, getTableLocation(table.getName()) + "/_delta_log").get(1).getProtocol())
                    .isEqualTo(new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of("variantType")), Optional.of(ImmutableSet.of("variantType", "appendOnly", "invariants"))));

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, ROW(CAST('two' AS VARIANT)))", 1);
            assertThat(query("SELECT id, r.v FROM " + table.getName()))
                    .matches("VALUES (1, CAST(NULL AS VARIANT)), (2, CAST('two' AS VARIANT))");
        }
    }

    @Test
    void testCheckpointAfterAddingVariantToRow()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_checkpoint_after_adding_variant_to_row_", "(x integer, v variant, r row(a integer)) WITH (checkpoint_interval = 3)")) {
            Path tableLocation = Path.of(URI.create(getTableLocation(table.getName())));
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, NULL, ROW(1))", 1);
            addNestedStatistics(1, tableLocation, "r", ImmutableList.of("a"));
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, NULL, ROW(2))", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, NULL, ROW(3))", 1);
            String file = getAddedFiles(1, tableLocation).getFirst().getPath();
            assertThat(readCheckpointStatistics(3, tableLocation).get(file).getMinValues()).contains(ImmutableMap.of("x", 1L, "r", ImmutableMap.of("a", 10L)));

            // Another engine adds a variant as the first field of the row
            appendRowFieldsChange(
                    4,
                    tableLocation,
                    fields -> fields.insertObject(0)
                            .put("name", "v")
                            .put("type", "variant")
                            .put("nullable", true)
                            .putObject("metadata"),
                    ImmutableMap.of());
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (5, NULL, ROW(CAST(5 AS VARIANT), 5))", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (6, NULL, ROW(NULL, 6))", 1);

            // Rows with a variant have no min and max
            DeltaLakeJsonFileStatistics statistics = readCheckpointStatistics(6, tableLocation).get(file);
            assertThat(statistics.getMinValues()).contains(ImmutableMap.of("x", 1L));
            assertThat(statistics.getMaxValues()).contains(ImmutableMap.of("x", 1L));
            assertThat(statistics.getNullCount()).contains(ImmutableMap.of("x", 0L, "v", 1L, "r", ImmutableMap.of("a", 0L)));
        }
    }

    @Test
    void testReplaceTableWithVariantColumn()
            throws Exception
    {
        for (String definition : ImmutableList.of("(id integer, v variant)", "AS SELECT 2 id, CAST('two' AS VARIANT) v WHERE false")) {
            try (TestTable table = newTrinoTable("test_replace_table_with_variant_column_", "AS SELECT 1 id")) {
                getQueryRunner().execute("CREATE OR REPLACE TABLE " + table.getName() + " " + definition);
                ProtocolEntry protocolEntry = getEntriesFromJson(1, getTableLocation(table.getName()) + "/_delta_log").stream()
                        .map(DeltaLakeTransactionLogEntry::getProtocol)
                        .filter(Objects::nonNull)
                        .collect(onlyElement());
                assertThat(protocolEntry)
                        .isEqualTo(new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of("variantType")), Optional.of(ImmutableSet.of("variantType", "appendOnly", "invariants"))));

                assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, CAST('three' AS VARIANT))", 1);
                assertThat(query("TABLE " + table.getName()))
                        .matches("VALUES (3, CAST('three' AS VARIANT))");
            }
        }
    }

    @Test
    void testVariantOnlyTableStatistics()
    {
        try (TestTable table = newTrinoTable("test_variant_only_table_statistics_", "(v variant) WITH (checkpoint_interval = 1)")) {
            Path transactionLog = Path.of(URI.create(getTableLocation(table.getName()))).resolve("_delta_log");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES CAST(1 AS VARIANT)", 1);
            // the second checkpoint copies statistics from the first one
            assertUpdate("INSERT INTO " + table.getName() + " VALUES NULL", 1);
            assertThat(transactionLog.resolve("00000000000000000002.checkpoint.parquet")).exists();

            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertThat(query("TABLE " + table.getName())).matches("VALUES CAST(1 AS VARIANT), NULL");

            assertQueryFails("ANALYZE " + table.getName() + " WITH (columns = ARRAY['v'])", "\\QInvalid columns specified for analysis: [v]\\E");
            // the file statistics are complete, so ANALYZE must not replace them
            assertUpdate("ANALYZE " + table.getName(), 2);
            assertThat(transactionLog.resolve("00000000000000000003.json")).doesNotExist();
            assertQuery("SHOW STATS FOR " + table.getName(), "VALUES ('v', null, null, 0.5, null, null, null), (null, null, null, null, 2.0, null, null)");
        }
    }

    /**
     * @see deltalake.variant_shredding
     */
    @Test
    void testReadShreddedVariant()
    {
        assertThat(query("SELECT id, v, r FROM variant_shredding"))
                .skippingTypesCheck()
                .matches("SELECT id, v, ROW(id, v) FROM (VALUES " + shreddedVariantRows() + ") t(id, v)");
        assertThat(query("SELECT id, CAST(v['a'] AS bigint), CAST(v['B'] AS varchar), CAST(r.rv['a'] AS bigint) FROM variant_shredding WHERE id <> 3"))
                .matches(
                        """
                        VALUES
                        (1, BIGINT '1', VARCHAR 'before', BIGINT '1'),
                        (2, NULL, NULL, NULL),
                        (10, 10, 'name10', 10),
                        (12, 12, 'name12', 12),
                        (20, 20, 'twenty', 20),
                        (21, 21, 'twenty one', 21)
                        """);
        assertThat(query("SELECT id FROM variant_shredding WHERE v IS NULL")).matches("VALUES 2");
        assertThat(query("SELECT id FROM variant_shredding WHERE id >= 10 AND CAST(v['a'] AS bigint) = 20")).matches("VALUES 20");
    }

    /**
     * @see deltalake.variant_shredding
     */
    @Test
    void testWriteToTableWithVariantShredding()
            throws Exception
    {
        testWriteToTableWithVariantShredding(VARIANT_SHREDDING_FEATURE_NAME);
        testWriteToTableWithVariantShredding(VARIANT_SHREDDING_PREVIEW_FEATURE_NAME);
    }

    private void testWriteToTableWithVariantShredding(String shreddingFeature)
            throws Exception
    {
        String tableName = "test_write_variant_shredding_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/variant_shredding").toURI()).toPath(), tableLocation);
        // The checkpoint interval is 4 and the table has a checkpoint at version 4, so the last write below creates the next one
        long checkpointVersion = 8;
        if (shreddingFeature.equals(VARIANT_SHREDDING_PREVIEW_FEATURE_NAME)) {
            // Open source Delta Lake uses the preview name by default. The checkpoint has the final name, so read the feature from the log
            Path transactionLog = tableLocation.resolve("_delta_log");
            Files.delete(transactionLog.resolve("_last_checkpoint"));
            Files.delete(transactionLog.resolve("00000000000000000004.checkpoint.parquet"));
            Path protocolLog = transactionLog.resolve("00000000000000000002.json");
            Files.writeString(protocolLog, Files.readString(protocolLog).replace("\"" + VARIANT_SHREDDING_FEATURE_NAME + "\"", "\"" + VARIANT_SHREDDING_PREVIEW_FEATURE_NAME + "\""));
            // This copy has no checkpoint, so the first write below creates one
            checkpointVersion = 6;
        }
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Both rows are in shredded files, and the file with id 10 already has a deletion vector. Keep id 12, which has an untyped value for a typed column
        assertUpdate("DELETE FROM " + tableName + " WHERE id IN (10, 21)", 2);
        assertUpdate("INSERT INTO " + tableName + " VALUES (30, CAST(JSON '{\"a\":30}' AS VARIANT), ROW(30, CAST(JSON '{\"a\":30}' AS VARIANT)))", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (31, NULL, ROW(31, NULL))", 1);
        assertThat(tableLocation.resolve("_delta_log/%020d.checkpoint.parquet".formatted(checkpointVersion))).exists();
        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "')");

        @Language("SQL") String expected = "SELECT id, v, ROW(id, v) FROM (VALUES " + shreddedVariantRows() + ", (30, CAST(JSON '{\"a\":30}' AS VARIANT)), (31, NULL)) t(id, v) WHERE id NOT IN (10, 21)";
        assertThat(query("SELECT id, v, r FROM " + tableName)).skippingTypesCheck().matches(expected);
        assertThat(query("SELECT value FROM \"" + tableName + "$properties\" WHERE key = 'delta.feature." + shreddingFeature + "'"))
                .matches("VALUES VARCHAR 'supported'");

        assertThat(readDataFileSchema(tableName, 12).toString()).contains("typed_value");
        assertThat(readDataFileSchema(tableName, 20).toString()).contains("typed_value");
        assertThat(readDataFileSchema(tableName, 30).toString()).contains("VARIANT(1)").doesNotContain("typed_value");

        // Rewriting the shredded files produces a file that is not shredded
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize");
        assertThat(query("SELECT id, v, r FROM " + tableName)).skippingTypesCheck().matches(expected);
        assertThat(readDataFileSchema(tableName, 12).toString()).contains("VARIANT(1)").doesNotContain("typed_value");

        assertUpdate("DROP TABLE " + tableName);
    }

    private MessageType readDataFileSchema(String tableName, int id)
            throws IOException
    {
        Path dataFile = Path.of(URI.create((String) computeScalar("SELECT \"$path\" FROM " + tableName + " WHERE id = " + id)));
        try (TrinoParquetDataSource dataSource = new TrinoParquetDataSource(new LocalInputFile(dataFile.toFile()), ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats())) {
            return MetadataReader.readFooter(dataSource, Optional.empty()).getFileMetaData().getSchema();
        }
    }

    // The id and v columns of deltalake.variant_shredding
    private static String shreddedVariantRows()
    {
        // The string that id 12 has in the mixed field does not match the BIGINT shredded column, so the file stores it in the untyped value column
        return """
               (1, CAST(JSON '{"a":1,"B":"before","n":{"x":1.5}}' AS VARIANT)),
               (2, NULL),
               (3, CAST(JSON 'null' AS VARIANT)),
               (10, %s),
               (12, %s),
               (20, CAST(JSON '{"a":20,"B":"twenty"}' AS VARIANT)),
               (21, CAST(JSON '{"a":21,"B":"twenty one"}' AS VARIANT))
               """.formatted(shreddedVariantObject(10, "2026-01-11", "10"), shreddedVariantObject(12, "2026-01-13", "'text'"));
    }

    private static String shreddedVariantObject(int id, String date, String mixed)
    {
        return """
               CAST(MAP(
                   ARRAY['a', 'B', 'n', 'ts', 'd', 'tn', 'dbl', 'bool', 'bin', 'mixed'],
                   ARRAY[
                       CAST(%1$s AS VARIANT),
                       CAST('name%1$s' AS VARIANT),
                       CAST(MAP(ARRAY['x'], ARRAY[DECIMAL '%1$s.5']) AS VARIANT),
                       CAST(TIMESTAMP '%2$s 00:00:00.000000 UTC' AS VARIANT),
                       CAST(DATE '%2$s' AS VARIANT),
                       CAST(TIMESTAMP '2026-01-01 00:00:00.000000' AS VARIANT),
                       CAST(DOUBLE '%1$s' AS VARIANT),
                       CAST(%1$s = 10 AS VARIANT),
                       CAST(X'01' AS VARIANT),
                       CAST(%3$s AS VARIANT)]) AS VARIANT)
               """.formatted(id, date, mixed);
    }

    @Test
    public void testCorruptedManagedTableLocation()
            throws Exception
    {
        String tableName = "bad_person_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 id, 'person1' name", 1);
        String tableLocation = (String) computeScalar("SELECT DISTINCT regexp_replace(\"$path\", '/[^/]*$', '') FROM " + tableName);
        testCorruptedTableLocation(tableName, Path.of(URI.create(tableLocation)), true);
    }

    @Test
    public void testCorruptedExternalTableLocation()
            throws Exception
    {
        // create a bad_person table which is based on person table in temporary location
        String tableName = "bad_person_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(Path.of(getResourceLocation("databricks73/person").toURI()), tableLocation);
        getQueryRunner().execute(
                format("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')", tableName, tableLocation));
        testCorruptedTableLocation(tableName, tableLocation, false);
    }

    private void testCorruptedTableLocation(String tableName, Path tableLocation, boolean isManaged)
            throws Exception
    {
        Path transactionLogDirectory = tableLocation.resolve("_delta_log");

        // break the table by deleting all its files under transaction log
        deleteRecursively(transactionLogDirectory, ALLOW_INSECURE);

        // Flush the metadata cache before verifying operations on the table
        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "')");

        // Assert queries fail cleanly
        String corruptedTableMessageRegex = "(Metadata not found in transaction log for tpch\\." + tableName + "|Delta table tpch\\." + tableName + " has no commits)";
        assertQueryFails("TABLE " + tableName, corruptedTableMessageRegex);
        assertQueryFails("SELECT * FROM \"" + tableName + "$history\"", corruptedTableMessageRegex);
        assertQueryFails("SELECT * FROM \"" + tableName + "$properties\"", corruptedTableMessageRegex);
        assertQueryFails("SELECT * FROM \"" + tableName + "$partitions\"", corruptedTableMessageRegex);
        assertQueryFails("SELECT * FROM " + tableName + " WHERE false", corruptedTableMessageRegex);
        assertQueryFails("SELECT 1 FROM " + tableName + " WHERE false", corruptedTableMessageRegex);
        assertQueryFails("SHOW CREATE TABLE " + tableName, corruptedTableMessageRegex);
        assertQueryFails("CREATE TABLE a_new_table (LIKE " + tableName + " EXCLUDING PROPERTIES)", corruptedTableMessageRegex);
        assertQueryFails("DESCRIBE " + tableName, corruptedTableMessageRegex);
        assertQueryFails("SHOW COLUMNS FROM " + tableName, corruptedTableMessageRegex);
        assertQueryFails("SHOW STATS FOR " + tableName, corruptedTableMessageRegex);
        assertQueryFails("ANALYZE " + tableName, corruptedTableMessageRegex);
        assertQueryFails("ALTER TABLE " + tableName + " EXECUTE optimize", corruptedTableMessageRegex);
        assertQueryFails("ALTER TABLE " + tableName + " EXECUTE vacuum", corruptedTableMessageRegex);
        assertQueryFails("ALTER TABLE " + tableName + " RENAME TO bad_person_some_new_name", corruptedTableMessageRegex);
        assertQueryFails("ALTER TABLE " + tableName + " ADD COLUMN foo int", corruptedTableMessageRegex);
        // TODO (https://github.com/trinodb/trino/issues/16248) ADD field
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN foo", corruptedTableMessageRegex);
        assertQueryFails("ALTER TABLE " + tableName + " DROP COLUMN foo.bar", corruptedTableMessageRegex);
        assertQueryFails("ALTER TABLE " + tableName + " SET PROPERTIES change_data_feed_enabled = true", corruptedTableMessageRegex);
        assertQueryFails("INSERT INTO " + tableName + " VALUES (NULL)", corruptedTableMessageRegex);
        assertQueryFails("UPDATE " + tableName + " SET foo = 'bar'", corruptedTableMessageRegex);
        assertQueryFails("DELETE FROM " + tableName, corruptedTableMessageRegex);
        assertQueryFails("MERGE INTO  " + tableName + " USING (SELECT 1 a) input ON true WHEN MATCHED THEN DELETE", corruptedTableMessageRegex);
        assertQueryFails("TRUNCATE TABLE " + tableName, corruptedTableMessageRegex);
        assertQueryFails("COMMENT ON TABLE " + tableName + " IS NULL", corruptedTableMessageRegex);
        assertQueryFails("COMMENT ON COLUMN " + tableName + ".foo IS NULL", corruptedTableMessageRegex);
        assertQueryFails("CALL system.vacuum(CURRENT_SCHEMA, '" + tableName + "', '7d')", corruptedTableMessageRegex);
        assertQueryFails("SELECT * FROM TABLE(system.table_changes(CURRENT_SCHEMA, '" + tableName + "'))", corruptedTableMessageRegex);
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + " (id INTEGER)", corruptedTableMessageRegex);
        assertQuerySucceeds("CALL system.drop_extended_stats(CURRENT_SCHEMA, '" + tableName + "')");

        // Avoid failing metadata queries
        assertQuery("SHOW TABLES LIKE 'bad\\_person\\_%' ESCAPE '\\'", "VALUES '" + tableName + "'");
        assertQueryReturnsEmptyResult("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = CURRENT_SCHEMA AND table_name LIKE 'bad\\_person\\_%' ESCAPE '\\'");
        assertQueryReturnsEmptyResult("SELECT column_name, data_type FROM system.jdbc.columns WHERE table_cat = CURRENT_CATALOG AND table_schem = CURRENT_SCHEMA AND table_name LIKE 'bad\\_person\\_%' ESCAPE '\\'");

        // DROP TABLE should succeed so that users can remove their corrupted table
        getQueryRunner().execute("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        if (isManaged) {
            assertThat(tableLocation.toFile()).doesNotExist().as("Table location should not exist");
        }
        else {
            assertThat(tableLocation.toFile()).exists().as("Table location should exist");
        }
    }

    /**
     * @see deltalake.stats_with_minmax_nulls
     */
    @Test
    public void testStatsWithMinMaxValuesAsNulls()
    {
        assertQuery(
                "SELECT * FROM stats_with_minmax_nulls",
                """
                VALUES
                (0, 1),
                (1, 2),
                (3, 4),
                (3, 7),
                (NULL, NULL),
                (NULL, NULL)
                """);
        assertQuery(
                "SHOW STATS FOR stats_with_minmax_nulls",
                """
                VALUES
                ('id', null, null, 0.3333333333333333, null, 0, 3),
                ('id2', null, null, 0.3333333333333333, null, 1, 7),
                (null, null, null, null, 6.0, null, null)
                """);
    }

    /**
     * @see deltalake.multipart_checkpoint
     */
    @Test
    public void testReadMultipartCheckpoint()
            throws Exception
    {
        String tableName = "test_multipart_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/multipart_checkpoint").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertThat(query("DESCRIBE " + tableName)).result().projected("Column", "Type").skippingTypesCheck().matches("VALUES ('c', 'integer')");
        assertThat(query("SELECT * FROM " + tableName)).matches("VALUES 1, 2, 3, 4, 5, 6, 7");
    }

    /**
     * @see deltalake.multipart_v2_checkpoint
     */
    @Test
    public void testReadMultipartV2Checkpoint()
            throws Exception
    {
        String tableName = "test_multipart_v2_checkpoint_" + randomNameSuffix();
        Path tableLocation = Files.createTempFile(tableName, null);
        copyDirectoryContents(new File(Resources.getResource("deltalake/multipart_v2_checkpoint").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table('%s', '%s', '%s')".formatted(getSession().getSchema().orElseThrow(), tableName, tableLocation.toUri()));
        assertThat(query("DESCRIBE " + tableName)).result().projected("Column", "Type").skippingTypesCheck().matches("VALUES ('a', 'integer'), ('b', 'integer')");
        assertThat(query("SELECT * FROM " + tableName)).matches("VALUES (1,2), (3,4), (5,6), (7,8)");
    }

    @Test
    public void testTimeTravelWithMultipartCheckpoint()
            throws Exception
    {
        String tableName = "test_time_travel_multipart_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/multipart_checkpoint").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Version 6 has multipart checkpoint
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 5")).matches("VALUES 1, 2, 3, 4, 5");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 6")).matches("VALUES 1, 2, 3, 4, 5, 6");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 7")).matches("VALUES 1, 2, 3, 4, 5, 6, 7");

        // use temporal version syntax
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 06:53:09.907 UTC'")).matches("VALUES 1, 2, 3, 4, 5");
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 06:53:14.248 UTC'")).matches("VALUES 1, 2, 3, 4, 5, 6");
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 06:53:26.526 UTC'")).matches("VALUES 1, 2, 3, 4, 5, 6, 7");

        // Redo the time travel without _last_checkpoint file
        Files.delete(tableLocation.resolve("_delta_log/_last_checkpoint"));
        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "')");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 5")).matches("VALUES 1, 2, 3, 4, 5");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 6")).matches("VALUES 1, 2, 3, 4, 5, 6");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 7")).matches("VALUES 1, 2, 3, 4, 5, 6, 7");

        // use temporal version syntax
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 06:53:09.907 UTC'")).matches("VALUES 1, 2, 3, 4, 5");
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 06:53:14.248 UTC'")).matches("VALUES 1, 2, 3, 4, 5, 6");
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 06:53:26.526 UTC'")).matches("VALUES 1, 2, 3, 4, 5, 6, 7");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTimeTravelWithTimestampInSessionTimeZone()
            throws Exception
    {
        String tableName = "test_time_travel_timestamp_session_time_zone_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/multipart_checkpoint").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        Session viennaSession = Session.builder(getSession()).setTimeZoneKey(TimeZoneKey.getTimeZoneKey("Europe/Vienna")).build();
        Session losAngelesSession = Session.builder(getSession()).setTimeZoneKey(TimeZoneKey.getTimeZoneKey("America/Los_Angeles")).build();

        // Version 6 was committed at 2023-10-16 06:53:14.248 UTC
        assertThat(query(viennaSession, "SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 08:53:14.247'")).matches("VALUES 1, 2, 3, 4, 5");
        assertThat(query(viennaSession, "SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 08:53:14.248'")).matches("VALUES 1, 2, 3, 4, 5, 6");
        assertThat(query(losAngelesSession, "SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-15 23:53:14.247'")).matches("VALUES 1, 2, 3, 4, 5");
        assertThat(query(losAngelesSession, "SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '2023-10-15 23:53:14.248'")).matches("VALUES 1, 2, 3, 4, 5, 6");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testReadVersionedAndLatestTableInSameQuery()
    {
        try (TestTable table = newTrinoTable("test_read_versioned_and_latest_same_query", "AS SELECT 1 id")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);

            assertReadVersionedAndLatestTableInSameQuery(table.getName(), "FOR VERSION AS OF 0", "VALUES 1", "VALUES 1, 2");
        }
    }

    /**
     * @see deltalake.multipart_checkpoint
     */
    @Test
    void testReadTemporalVersionedAndLatestTableInSameQuery()
            throws Exception
    {
        String tableName = "test_read_temporal_versioned_and_latest_same_query_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/multipart_checkpoint").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertReadVersionedAndLatestTableInSameQuery(
                tableName,
                "FOR TIMESTAMP AS OF TIMESTAMP '2023-10-16 06:53:09.907 UTC'",
                "VALUES 1, 2, 3, 4, 5",
                "VALUES 1, 2, 3, 4, 5, 6, 7");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.checksum
     */
    @Test
    void testReadVersionedAndLatestTableInSameQueryWithChecksumFile()
            throws Exception
    {
        String tableName = "test_read_versioned_and_latest_same_query_checksum_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/checksum").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertReadVersionedAndLatestTableInSameQuery(tableName, "FOR VERSION AS OF 0", "SELECT 1 WHERE false", "VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    private void assertReadVersionedAndLatestTableInSameQuery(String tableName, String versionClause, @Language("SQL") String expectedVersionedRows, @Language("SQL") String expectedLatestRows)
    {
        String versionedTable = "(SELECT * FROM " + tableName + " " + versionClause + ")";
        String latestTable = "(SELECT * FROM " + tableName + ")";
        String expectedVersionedTable = "(" + expectedVersionedRows + ")";
        String expectedLatestTable = "(" + expectedLatestRows + ")";

        assertThat(query("SELECT 'versioned', * FROM " + versionedTable + " UNION ALL SELECT 'latest', * FROM " + latestTable))
                .matches("SELECT 'versioned', * FROM " + expectedVersionedTable + " UNION ALL SELECT 'latest', * FROM " + expectedLatestTable);
        assertThat(query("SELECT 'latest', * FROM " + latestTable + " UNION ALL SELECT 'versioned', * FROM " + versionedTable))
                .matches("SELECT 'latest', * FROM " + expectedLatestTable + " UNION ALL SELECT 'versioned', * FROM " + expectedVersionedTable);

        assertThat(query("SELECT * FROM " + versionedTable + " CROSS JOIN " + latestTable))
                .matches("SELECT * FROM " + expectedVersionedTable + " CROSS JOIN " + expectedLatestTable);
        assertThat(query("SELECT * FROM " + latestTable + " CROSS JOIN " + versionedTable))
                .matches("SELECT * FROM " + expectedLatestTable + " CROSS JOIN " + expectedVersionedTable);
    }

    @Test
    void testReadVersionedAndLatestTableInSameTransaction()
    {
        try (TestTable table = newTrinoTable("test_read_versioned_and_latest_same_transaction", "AS SELECT 1 id")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);

            inTransaction(session -> {
                assertThat(query(session, "SELECT * FROM " + table.getName() + " FOR VERSION AS OF 0")).matches("VALUES 1");
                assertThat(query(session, "SELECT * FROM " + table.getName())).matches("VALUES 1, 2");
            });
            inTransaction(session -> {
                assertThat(query(session, "SELECT * FROM " + table.getName())).matches("VALUES 1, 2");
                assertThat(query(session, "SELECT * FROM " + table.getName() + " FOR VERSION AS OF 0")).matches("VALUES 1");
                assertThat(query(session, "SELECT * FROM " + table.getName())).matches("VALUES 1, 2");
            });
        }
    }

    /**
     * @see deltalake.checksum
     */
    @Test
    void testReadLatestTableAfterConcurrentCommitInSameTransactionWithChecksumFile()
            throws Exception
    {
        String tableName = "test_read_latest_after_commit_same_transaction_checksum_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/checksum").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        inTransaction(session -> {
            // The first read loads the metadata from the checksum file and pins version 1 as the latest
            assertThat(query(session, "SELECT * FROM " + tableName)).matches("VALUES 1");

            // A concurrent writer commits version 2, which must stay invisible to this transaction
            try {
                Files.writeString(tableLocation.resolve("_delta_log/00000000000000000002.json"), "{\"commitInfo\":{\"timestamp\":1771884422000,\"operation\":\"MANUAL UPDATE\",\"isBlindAppend\":true}}\n");
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }

            assertThat(query(session, "SELECT * FROM " + tableName)).matches("VALUES 1");
            assertQueryReturnsEmptyResult(session, "SELECT * FROM " + tableName + " FOR VERSION AS OF 0");
            assertThat(query(session, "SELECT * FROM " + tableName)).matches("VALUES 1");
        });

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTimeTravelWithV2Checkpoint()
            throws Exception
    {
        testTimeTravelWithV2Checkpoint("deltalake/v2_checkpoint_json");
        testTimeTravelWithV2Checkpoint("deltalake/v2_checkpoint_parquet");
        testTimeTravelWithV2Checkpoint("databricks133/v2_checkpoint_json");
        testTimeTravelWithV2Checkpoint("databricks133/v2_checkpoint_parquet");
    }

    private void testTimeTravelWithV2Checkpoint(String resourceName)
            throws Exception
    {
        String tableName = "test_time_travel_v2_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource(resourceName).toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Version 1 has v2 checkpoint
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName + " FOR VERSION AS OF 0");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 1")).matches("VALUES (1, 2)");

        // Redo the time travel without _last_checkpoint file
        Files.delete(tableLocation.resolve("_delta_log/_last_checkpoint"));
        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "')");
        assertQueryReturnsEmptyResult("SELECT * FROM " + tableName + " FOR VERSION AS OF 0");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 1")).matches("VALUES (1, 2)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTimeTravelWithV2CheckpointUsingTemporal()
            throws Exception
    {
        testTimeTravelWithV2CheckpointWithTemporalVersion("deltalake/v2_checkpoint_json_using_temporal", "2025-01-30 13:14:58.530 UTC", "2025-01-30 13:15:05.942 UTC");
        testTimeTravelWithV2CheckpointWithTemporalVersion("deltalake/v2_checkpoint_parquet_using_temporal", "2025-01-31 02:35:49.788 UTC", "2025-01-31 02:36:28.433 UTC");
    }

    private void testTimeTravelWithV2CheckpointWithTemporalVersion(String resourceName, String v2TimestampWithZone, String v3TimestampWithZone)
            throws Exception
    {
        String tableName = "test_time_travel_v2_checkpoint_using_temporal_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource(resourceName).toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        // Version 2 has v2 checkpoint
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '" + v2TimestampWithZone + "'")).matches("VALUES (1, 2), (3, 4)");
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '" + v3TimestampWithZone + "'")).matches("VALUES (1, 2), (3, 4), (5, 6)");

        // Redo the time travel without _last_checkpoint file
        Files.delete(tableLocation.resolve("_delta_log/_last_checkpoint"));
        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "')");
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '" + v2TimestampWithZone + "'")).matches("VALUES (1, 2), (3, 4)");
        assertThat(query("SELECT * FROM " + tableName + " FOR TIMESTAMP AS OF TIMESTAMP '" + v3TimestampWithZone + "'")).matches("VALUES (1, 2), (3, 4), (5, 6)");

        assertUpdate("DROP TABLE " + tableName);
    }

    /**
     * @see deltalake.partition_values_parsed
     */
    @Test
    public void testDeltaLakeWithPartitionValuesParsed()
            throws Exception
    {
        testPartitionValuesParsed("deltalake/partition_values_parsed");
    }

    /**
     * @see trino432.partition_values_parsed
     */
    @Test
    public void testTrinoWithoutPartitionValuesParsed()
            throws Exception
    {
        testPartitionValuesParsed("trino432/partition_values_parsed");
    }

    private void testPartitionValuesParsed(String resourceName)
            throws Exception
    {
        String tableName = "test_partition_values_parsed_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource(resourceName).toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part = 10 AND string_part = 'part1'"))
                .matches("VALUES 1");
        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part != 10"))
                .matches("VALUES 2");
        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part > 10"))
                .matches("VALUES 2");
        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part >= 10"))
                .matches("VALUES 1, 2");
        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part IN (10, 20)"))
                .matches("VALUES 1, 2");
        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part IS NULL AND string_part IS NULL"))
                .matches("VALUES 3");
        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part IS NOT NULL AND string_part IS NOT NULL"))
                .matches("VALUES 1, 2");

        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part = 10 AND string_part = 'unmatched partition condition'"))
                .returnsEmptyResult();
        assertThat(query("SELECT id FROM " + tableName + " WHERE int_part IS NULL AND string_part IS NOT NULL"))
                .returnsEmptyResult();
    }

    /**
     * @see databricks133.parsed_stats_struct
     */
    @Test
    public void testCheckpointFilteringForParsedStatsContainingNestedRows()
            throws Exception
    {
        String tableName = "test_parsed_stats_struct_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks133/parsed_stats_struct").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertThat(query("SELECT * FROM " + tableName))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        (100, 1, row(1, 'ala')),
                        (200, 2, row(2, 'kota')),
                        (300, 3, row(3, 'osla')),
                        (400, 4, row(4, 'zulu'))
                        """);

        assertThat(query("SELECT id FROM " + tableName + " WHERE part BETWEEN 100 AND 300")).matches("VALUES 1, 2, 3");
        assertThat(query("SELECT root.entry_two FROM " + tableName + " WHERE part BETWEEN 100 AND 300"))
                .skippingTypesCheck()
                .matches("VALUES 'ala', 'kota', 'osla'");
        // show stats with predicate
        assertThat(query("SHOW STATS FOR (SELECT id FROM " + tableName + " WHERE part = 100)"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        ('id', NULL, NULL, DOUBLE '0.0' , NULL, '1', '1'),
                        (NULL, NULL, NULL, NULL, DOUBLE '1.0', NULL, NULL)
                        """);
    }

    /**
     * @see databricks133.parsed_stats_case_sensitive
     */
    @Test
    public void testCheckpointFilteringForParsedStatsWithCaseSensitiveColumnNames()
            throws Exception
    {
        String tableName = "test_parsed_stats_case_sensitive_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks133/parsed_stats_case_sensitive").toURI()).toPath(), tableLocation);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertThat(query("SELECT * FROM " + tableName))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        (100, 1, 'ala'),
                        (200, 2, 'kota'),
                        (300, 3, 'osla'),
                        (400, 4, 'zulu')
                        """);

        assertThat(query("SELECT a_NuMbEr FROM " + tableName + " WHERE part BETWEEN 100 AND 300")).matches("VALUES 1, 2, 3");
        assertThat(query("SELECT a_StRiNg FROM " + tableName + " WHERE part BETWEEN 100 AND 300"))
                .skippingTypesCheck()
                .matches("VALUES 'ala', 'kota', 'osla'");
        // show stats with predicate
        assertThat(query("SHOW STATS FOR (SELECT a_NuMbEr FROM " + tableName + " WHERE part BETWEEN 100 AND 300)"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        ('a_NuMbEr', NULL, NULL, DOUBLE '0.0' , NULL, '1', '3'),
                        (NULL, NULL, NULL, NULL, DOUBLE '3.0', NULL, NULL)
                        """);
    }

    /**
     * @see deltalake.partition_values_parsed_all_types
     */
    @Test
    public void testDeltaLakeWithPartitionValuesParsedAllTypes()
            throws Exception
    {
        String tableName = "test_partition_values_parsed_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/partition_values_parsed_all_types").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertPartitionValuesParsedCondition(tableName, 1, "part_boolean = true");
        assertPartitionValuesParsedCondition(tableName, 1, "part_tinyint = 1");
        assertPartitionValuesParsedCondition(tableName, 1, "part_smallint = 10");
        assertPartitionValuesParsedCondition(tableName, 1, "part_int = 100");
        assertPartitionValuesParsedCondition(tableName, 1, "part_bigint = 1000");
        assertPartitionValuesParsedCondition(tableName, 1, "part_short_decimal = CAST('123.12' AS DECIMAL(5,2))");
        assertPartitionValuesParsedCondition(tableName, 1, "part_long_decimal = CAST('123456789012345678.123' AS DECIMAL(21,3))");
        assertPartitionValuesParsedCondition(tableName, 1, "part_double = 1.2");
        assertPartitionValuesParsedCondition(tableName, 1, "part_float = 3.4");
        assertPartitionValuesParsedCondition(tableName, 1, "part_varchar = 'a'");
        assertPartitionValuesParsedCondition(tableName, 1, "part_date = DATE '2020-08-21'");
        assertPartitionValuesParsedCondition(tableName, 1, "part_timestamp = TIMESTAMP '2020-10-21 01:00:00.123 UTC'");
        assertPartitionValuesParsedCondition(tableName, 1, "part_timestamp_ntz = TIMESTAMP '2023-01-02 01:02:03.456'");

        assertPartitionValuesParsedCondition(tableName, 3, "part_boolean IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_tinyint IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_smallint IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_int IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_bigint IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_short_decimal IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_long_decimal IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_double IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_float IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_varchar IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_date IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_timestamp IS NULL");
        assertPartitionValuesParsedCondition(tableName, 3, "part_timestamp_ntz IS NULL");
    }

    /**
     * @see deltalake.partition_values_parsed_all_types
     */
    @Test
    public void testDeltaLakeWritePartitionValuesParsedAllTypesInCheckpoint()
            throws Exception
    {
        String tableName = "test_write_partition_values_parsed_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/partition_values_parsed_all_types").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT * FROM " + tableName))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, true, TINYINT '1', SMALLINT '10', 100, BIGINT '1000', CAST('123.12' AS DECIMAL(5,2)), CAST('123456789012345678.123' AS DECIMAL(21,3)), DOUBLE '1.2', REAL '3.4', 'a', DATE '2020-08-21', TIMESTAMP '2020-10-21 01:00:00.123 UTC', TIMESTAMP '2023-01-02 01:02:03.456'),
                            (2, false, TINYINT '2', SMALLINT '20', 200, BIGINT '2000', CAST('223.12' AS DECIMAL (5,2)), CAST('223456789012345678.123' AS DECIMAL(21,3)), DOUBLE '10.2', REAL '30.4', 'b', DATE '2020-08-22', TIMESTAMP '2020-10-22 01:00:00.123 UTC', TIMESTAMP '2023-01-03 01:02:03.456'),
                            (3, null, null, null, null, null, null, null, null, null, null, null, null, null)
                        """);

        // Create a new checkpoint
        assertUpdate("INSERT INTO " + tableName + " VALUES (4, false, TINYINT '4', SMALLINT '40', 400, BIGINT '4000', CAST('444.44' AS DECIMAL(5,2)), CAST('4444444.444' AS DECIMAL(21,3)), DOUBLE '4.4', REAL '4.4', 'd', DATE '2020-08-24', TIMESTAMP '2020-10-24 01:00:00.123 UTC', TIMESTAMP '2023-01-04 01:02:03.456')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (5, false, TINYINT '5', SMALLINT '50', 500, BIGINT '5000', CAST('555.5' AS DECIMAL(5,2)), CAST('55555.55' AS DECIMAL(21,3)), DOUBLE '5.55', REAL '5.5555', 'd', DATE '2020-08-25', TIMESTAMP '2020-10-25 01:00:00.123 UTC', TIMESTAMP '2023-01-05 01:02:03.456')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (6, null, null, null, null, null, null, null, null, null, null, null, null, null)", 1);

        assertThat(query("SELECT * FROM " + tableName))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, true, TINYINT '1', SMALLINT '10', 100, BIGINT '1000', CAST('123.12' AS DECIMAL(5,2)), CAST('123456789012345678.123' AS DECIMAL(21,3)), DOUBLE '1.2', REAL '3.4', 'a', DATE '2020-08-21', TIMESTAMP '2020-10-21 01:00:00.123 UTC', TIMESTAMP '2023-01-02 01:02:03.456'),
                            (2, false, TINYINT '2', SMALLINT '20', 200, BIGINT '2000', CAST('223.12' AS DECIMAL (5,2)), CAST('223456789012345678.123' AS DECIMAL(21,3)), DOUBLE '10.2', REAL '30.4', 'b', DATE '2020-08-22', TIMESTAMP '2020-10-22 01:00:00.123 UTC', TIMESTAMP '2023-01-03 01:02:03.456'),
                            (3, null, null, null, null, null, null, null, null, null, null, null, null, null),
                            (4, false, TINYINT '4', SMALLINT '40', 400, BIGINT '4000', CAST('444.44' AS DECIMAL(5,2)), CAST('4444444.444' AS DECIMAL(21,3)), DOUBLE '4.4', REAL '4.4', 'd', DATE '2020-08-24', TIMESTAMP '2020-10-24 01:00:00.123 UTC', TIMESTAMP '2023-01-04 01:02:03.456'),
                            (5, false, TINYINT '5', SMALLINT '50', 500, BIGINT '5000', CAST('555.5' AS DECIMAL(5,2)), CAST('55555.55' AS DECIMAL(21,3)), DOUBLE '5.55', REAL '5.5555', 'd', DATE '2020-08-25', TIMESTAMP '2020-10-25 01:00:00.123 UTC', TIMESTAMP '2023-01-05 01:02:03.456'),
                            (6, null, null, null, null, null, null, null, null, null, null, null, null, null)
                        """);

        assertThat(query(
                """
                SELECT id
                FROM %s
                WHERE
                    part_boolean = true AND
                    part_tinyint = TINYINT '1' AND
                    part_smallint= SMALLINT '10' AND
                    part_int = 100 AND
                    part_bigint = BIGINT '1000' AND
                    part_short_decimal = CAST('123.12' AS DECIMAL(5,2)) AND
                    part_long_decimal = CAST('123456789012345678.123' AS DECIMAL(21,3)) AND
                    part_double = DOUBLE '1.2' AND
                    part_float = REAL '3.4' AND
                    part_varchar = 'a' AND
                    part_date = DATE '2020-08-21' AND
                    part_timestamp = TIMESTAMP '2020-10-21 01:00:00.123 UTC' AND
                    part_timestamp_ntz =TIMESTAMP '2023-01-02 01:02:03.456'\
                """.formatted(tableName)))
                .matches("VALUES 1");
    }

    /**
     * @see databricks133.partition_values_parsed_case_sensitive
     */
    @Test
    public void testDeltaLakeWritePartitionValuesParsedCaseSensitiveInCheckpoint()
            throws Exception
    {
        String tableName = "test_write_partition_values_parsed_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks133/partition_values_parsed_case_sensitive").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT * FROM " + tableName))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (100, 1, 'ala'),
                            (200, 2,'kota'),
                            (300, 3, 'osla')
                        """);

        // Create a new checkpoint
        assertUpdate("INSERT INTO " + tableName + " VALUES (400, 4, 'kon')", 1);
        assertThat(query("SELECT * FROM " + tableName))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (100, 1, 'ala'),
                            (200, 2,'kota'),
                            (300, 3, 'osla'),
                            (400, 4, 'kon')
                        """);
        assertThat(query("SELECT id FROM " + tableName + " WHERE part_NuMbEr = 1 AND part_StRiNg = 'ala'"))
                .matches("VALUES 100");
    }

    private void assertPartitionValuesParsedCondition(String tableName, int id, @Language("SQL") String condition)
    {
        assertThat(query("SELECT id FROM " + tableName + " WHERE " + condition))
                .matches("VALUES " + id);
    }

    @Test
    public void testReadV2Checkpoint()
            throws Exception
    {
        testReadV2Checkpoint("deltalake/v2_checkpoint_json");
        testReadV2Checkpoint("deltalake/v2_checkpoint_parquet");
        testReadV2Checkpoint("databricks133/v2_checkpoint_json");
        testReadV2Checkpoint("databricks133/v2_checkpoint_parquet");
    }

    private void testReadV2Checkpoint(String resourceName)
            throws Exception
    {
        String tableName = "test_v2_checkpoint_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        Path source = new File(Resources.getResource(resourceName).toURI()).toPath();
        copyDirectoryContents(source, tableLocation);
        assertThat(source.resolve("_delta_log/_last_checkpoint"))
                .content().contains("v2Checkpoint").contains("sidecar");

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        assertThat(query("DESCRIBE " + tableName))
                .result()
                .projected("Column", "Type")
                .skippingTypesCheck()
                .matches("VALUES ('a', 'integer'), ('b', 'integer')");
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 2)");

        // Write-operations should fail
        assertQueryFails(
                "INSERT INTO " + tableName + " VALUES (3, 4)",
                "\\QUnsupported writer features: [v2Checkpoint]");
        assertQueryFails(
                "UPDATE " + tableName + " SET a = 10",
                "\\QUnsupported writer features: [v2Checkpoint]");
        assertQueryFails(
                "DELETE FROM " + tableName,
                "\\QUnsupported writer features: [v2Checkpoint]");
        assertQueryFails(
                "TRUNCATE TABLE " + tableName,
                "\\QUnsupported writer features: [v2Checkpoint]");
        assertQueryFails(
                "MERGE INTO " + tableName + " USING (VALUES 42) t(dummy) ON false WHEN NOT MATCHED THEN INSERT VALUES (3, 4)",
                "\\QUnsupported writer features: [v2Checkpoint]");
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 2)");
    }

    @Test
    public void testTypeWidening()
            throws Exception
    {
        String tableName = "test_type_widening_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/type_widening").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("DESCRIBE " + tableName)).result().projected("Column", "Type")
                .skippingTypesCheck()
                .matches("VALUES ('col', 'integer')");
        assertQuery("SELECT * FROM " + tableName, "VALUES 127, 32767, 2147483647");

        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 0"))
                .returnsEmptyResult();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 1"))
                .matches("VALUES tinyint '127'");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 2"))
                .matches("VALUES smallint '127'");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 3"))
                .matches("VALUES smallint '127', smallint '32767'");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 4"))
                .matches("VALUES integer '127', integer '32767'");
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 5"))
                .matches("VALUES integer '127', integer '32767', integer '2147483647'");
    }

    /**
     * @see databricks153.type_widening_partition
     */
    @Test
    public void testTypeWideningNotSkippingUnsupportedPartitionColumns()
    {
        assertThat(query("DESCRIBE type_widening_partition")).result().projected("Column", "Type")
                .skippingTypesCheck()
                .matches("VALUES ('col', 'tinyint'), " +
                        "('byte_to_short', 'smallint'), " +
                        "('byte_to_int', 'integer'), " +
                        "('byte_to_long', 'bigint'), " +
                        "('byte_to_decimal', 'decimal(10,0)'), " +
                        "('byte_to_double', 'double'), " +
                        "('short_to_int', 'integer'), " +
                        "('short_to_long', 'bigint'), " +
                        "('short_to_decimal', 'decimal(10,0)'), " +
                        "('short_to_double', 'double'), " +
                        "('int_to_long', 'bigint'), " +
                        "('int_to_decimal', 'decimal(10,0)'), " +
                        "('int_to_double', 'double'), " +
                        "('long_to_decimal', 'decimal(20,0)'), " +
                        "('float_to_double', 'double'), " +
                        "('decimal_to_decimal', 'decimal(12,2)'), " +
                        "('date_to_timestamp', 'timestamp(6)')");
        assertThat(query("SELECT * FROM type_widening_partition FOR VERSION AS OF 0"))
                .returnsEmptyResult();
        assertThat(query("SELECT * FROM type_widening_partition FOR VERSION AS OF 1"))
                .matches("VALUES (tinyint '1', " +
                        "tinyint '1', " +
                        "tinyint '1', " +
                        "tinyint '1', " +
                        "tinyint '1', " +
                        "tinyint '1', " +
                        "smallint '1', " +
                        "smallint '1', " +
                        "smallint '1', " +
                        "smallint '1', " +
                        "integer '1', " +
                        "integer '1', " +
                        "integer '1', " +
                        "bigint '1', " +
                        "real '1', " +
                        "CAST('1' AS decimal(10,0)), " +
                        "DATE '2024-06-19')");
        assertThat(query("SELECT * FROM type_widening_partition FOR VERSION AS OF 18"))
                .matches("VALUES (tinyint '1', " +
                        "smallint '1', " +
                        "integer '1', " +
                        "bigint '1', " +
                        "CAST('1' AS decimal(10,0)), " +
                        "double '1', " +
                        "integer '1', " +
                        "bigint '1', " +
                        "CAST('1' AS decimal(10,0)), " +
                        "double '1', " +
                        "bigint '1', " +
                        "CAST('1' AS decimal(10,0)), " +
                        "double '1', " +
                        "CAST('1' AS decimal(20,0)), " +
                        "double '1', " +
                        "CAST('1' AS decimal(12,2)), " +
                        "CAST('2024-06-19' AS timestamp(6))), " +
                        "(tinyint '2', " +
                        "smallint '256', " +
                        "integer '35000', " +
                        "bigint '2147483650', " +
                        "CAST('9223372036' AS decimal(10,0)), " +
                        "double '9.323372040456E9', " +
                        "integer '35000', " +
                        "bigint '2147483650', " +
                        "CAST('9223372036' AS decimal(10,0)), " +
                        "double '9.323372040456E9', " +
                        "bigint '2147483650', " +
                        "CAST('9223372036' AS decimal(10,0)), " +
                        "double '9.323372040456E9', " +
                        "CAST('92233720368547758073' AS decimal(20,0)), " +
                        "double '3.403E38', " +
                        "CAST('9223372036.25' AS decimal(12,2)), " +
                        "TIMESTAMP '2021-07-01 08:43:28.123456')");
    }

    /**
     * @see databricks153.type_widening
     */
    @Test
    public void testTypeWideningSkippingUnsupportedColumns()
    {
        assertQuery("SELECT * FROM type_widening FOR VERSION AS OF 1", "VALUES (1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1, DATE '2024-06-19')");
        assertThat(query("DESCRIBE type_widening")).result().projected("Column", "Type")
                .skippingTypesCheck()
                .matches("VALUES ('byte_to_short', 'smallint'), ('byte_to_int', 'integer'), ('short_to_int', 'integer')");
        assertQuery("SELECT * FROM type_widening", "VALUES (1, 1, 1), (2, 2, 2)");
    }

    /**
     * @see databricks153.type_widening_nested
     */
    @Test
    public void testTypeWideningSkippingUnsupportedNested()
    {
        assertThat(query("DESCRIBE type_widening_nested")).result().projected("Column", "Type")
                .skippingTypesCheck()
                .isEmpty();
        assertQueryFails("SELECT s FROM type_widening_nested", "(.*)Column 's' cannot be resolved");
        assertQueryFails("SELECT * FROM type_widening_nested", "(.*)SELECT \\* not allowed from relation that has no columns");

        assertThat(query("SELECT * FROM type_widening_nested FOR VERSION AS OF 0"))
                .returnsEmptyResult();
        assertThat(query("SELECT * FROM type_widening_nested FOR VERSION AS OF 1"))
                .matches("VALUES (CAST(ROW(127) AS ROW (field tinyint)), CAST(ROW(127, ROW(15)) AS ROW (field tinyint, field2 ROW(inner_field tinyint))), MAP(ARRAY[tinyint '-128'], ARRAY[tinyint '127']), ARRAY[tinyint '127'])");

        // 2,3,4,5,6 versions changed nested fields from byte to short
        assertThat(query("SELECT * FROM type_widening_nested FOR VERSION AS OF 7"))
                .matches("VALUES (CAST(ROW(127) AS ROW (field smallint)), CAST(ROW(127, ROW(15)) AS ROW (field smallint, field2 ROW(inner_field smallint))), MAP(ARRAY[smallint '-128'], ARRAY[smallint '127']), ARRAY[smallint '127'])");

        assertThat(query("SELECT * FROM type_widening_nested FOR VERSION AS OF 8"))
                .matches("VALUES " +
                        "(CAST(ROW(127) AS ROW (field smallint)), CAST(ROW(127, ROW(15)) AS ROW (field smallint, field2 ROW(inner_field smallint))), MAP(ARRAY[smallint '-128'], ARRAY[smallint '127']), ARRAY[smallint '127'])," +
                        "(CAST(ROW(32767) AS ROW (field smallint)), CAST(ROW(32767, ROW(32767)) AS ROW (field smallint, field2 ROW(inner_field smallint))), MAP(ARRAY[smallint '-32768'], ARRAY[smallint '32767']), ARRAY[smallint '32767'])");

        // 9,10,11,12 versions changed nested fields from short to integer/double
        assertQueryFails("SELECT * FROM type_widening_nested FOR VERSION AS OF 13", "(.*)SELECT \\* not allowed from relation that has no columns");
    }

    @Test
    public void testTypeWideningNested()
            throws Exception
    {
        String tableName = "test_type_widening_nestd_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/type_widening_nested").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("DESCRIBE " + tableName)).result().projected("Column", "Type")
                .skippingTypesCheck()
                .matches("VALUES ('s', 'row(\"field\" integer)'), ('m', 'map(integer, integer)'), ('a', 'array(integer)')");
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES " +
                        "(CAST(ROW(127) AS ROW(field integer)), MAP(ARRAY[-128], ARRAY[127]), ARRAY[127])," +
                        "(CAST(ROW(32767) AS ROW(field integer)), MAP(ARRAY[-32768], ARRAY[32767]), ARRAY[32767])," +
                        "(CAST(ROW(2147483647) AS ROW(field integer)), MAP(ARRAY[-2147483648], ARRAY[2147483647]), ARRAY[2147483647])");

        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 0"))
                .returnsEmptyResult();
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 1"))
                .matches("VALUES (CAST(ROW(127) AS ROW(field tinyint)), MAP(ARRAY[tinyint '-128'], ARRAY[tinyint '127']), ARRAY[tinyint '127'])");

        // 2,3,4 versions changed nested fields from byte to short
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 5"))
                .matches("VALUES (CAST(ROW(127) AS ROW(field smallint)), MAP(ARRAY[smallint '-128'], ARRAY[smallint '127']), ARRAY[smallint '127'])");

        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 6"))
                .matches("VALUES " +
                        "(CAST(ROW(127) AS ROW(field smallint)), MAP(ARRAY[smallint '-128'], ARRAY[smallint '127']), ARRAY[smallint '127'])," +
                        "(CAST(ROW(32767) AS ROW(field smallint)), MAP(ARRAY[smallint '-32768'], ARRAY[smallint '32767']), ARRAY[smallint '32767'])");

        // 7,8,9 versions changed nested fields from short to int
        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 10"))
                .matches("VALUES " +
                        "(CAST(ROW(127) AS ROW(field integer)), MAP(ARRAY[integer '-128'], ARRAY[integer '127']), ARRAY[integer '127'])," +
                        "(CAST(ROW(32767) AS ROW(field integer)), MAP(ARRAY[integer '-32768'], ARRAY[integer '32767']), ARRAY[integer '32767'])");

        assertThat(query("SELECT * FROM " + tableName + " FOR VERSION AS OF 11"))
                .matches("VALUES " +
                        "(CAST(ROW(127) AS ROW(field integer)), MAP(ARRAY[-128], ARRAY[127]), ARRAY[127])," +
                        "(CAST(ROW(32767) AS ROW(field integer)), MAP(ARRAY[-32768], ARRAY[32767]), ARRAY[32767])," +
                        "(CAST(ROW(2147483647) AS ROW(field integer)), MAP(ARRAY[-2147483648], ARRAY[2147483647]), ARRAY[2147483647])");
    }

    @Test
    public void testTypeWideningUnsupported()
            throws Exception
    {
        String tableName = "test_type_widening_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/type_widening_unsupported").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertQueryFails("SELECT * FROM " + tableName, "(.*)SELECT \\* not allowed from relation that has no columns");
        assertQueryFails("SELECT col FROM " + tableName, "(.*)Column 'col' cannot be resolved");
    }

    /**
     * @see deltalake.no_columns
     */
    @Test
    public void testTableWithoutColumns()
            throws Exception
    {
        // Delta Lake on Spark can create a table without columns, as spark.databricks.delta.createEmptySchemaTable.enabled defaults to true
        // Table metadata is read from the checksum file when it exists, and from the transaction log otherwise, so test both
        testTableWithoutColumns(false);
        testTableWithoutColumns(true);
    }

    private void testTableWithoutColumns(boolean withChecksum)
            throws Exception
    {
        String tableName = "test_table_without_columns_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a integer)");
        Path tableLocation = Path.of(URI.create(getTableLocation(tableName)));
        // Replace the transaction log with one whose schema has no fields, as register_table rejects such a table
        deleteRecursively(tableLocation.resolve("_delta_log"), ALLOW_INSECURE);
        copyDirectoryContents(new File(Resources.getResource("deltalake/no_columns").toURI()).toPath(), tableLocation);
        if (!withChecksum) {
            Files.delete(tableLocation.resolve("_delta_log/00000000000000000000.crc"));
        }
        assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '%s')".formatted(tableName));

        String expectedMessage = "Delta table tpch.%s has no columns".formatted(tableName);
        assertThat(query("SHOW COLUMNS FROM " + tableName)).failure()
                .hasErrorCode(DELTA_LAKE_INVALID_SCHEMA)
                .hasMessage(expectedMessage);
        assertThat(query("DESCRIBE " + tableName)).failure()
                .hasErrorCode(DELTA_LAKE_INVALID_SCHEMA)
                .hasMessage(expectedMessage);
        assertThat(query("SELECT * FROM " + tableName)).failure()
                .hasErrorCode(DELTA_LAKE_INVALID_SCHEMA)
                .hasMessage(expectedMessage);
        assertThat(query("ALTER TABLE " + tableName + " ADD COLUMN col integer")).failure()
                .hasErrorCode(DELTA_LAKE_INVALID_SCHEMA)
                .hasMessage(expectedMessage);

        // Metadata listing skips the table instead of failing
        assertQuery("SHOW TABLES LIKE '" + tableName + "'", "VALUES '" + tableName + "'");
        assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = CURRENT_SCHEMA AND table_name = '" + tableName + "'");

        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
    }

    /**
     * @see deltalake.no_columns
     */
    @Test
    public void testRegisterTableWithoutColumns()
            throws Exception
    {
        String tableName = "test_register_table_without_columns_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/no_columns").toURI()).toPath(), tableLocation);

        assertThat(query("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri())))
                .failure()
                .hasErrorCode(DELTA_LAKE_INVALID_SCHEMA)
                .hasMessage("Cannot register table tpch.%s: the schema at %s has no columns".formatted(tableName, tableLocation.toUri()));
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
    }

    /**
     * @see deltalake.allow_column_defaults
     */
    @Test
    public void testUnsupportedWriterFeature()
    {
        assertQuery("SELECT * FROM allow_column_defaults", "VALUES (1, 16)");

        assertQueryFails(
                "ALTER TABLE allow_column_defaults ADD COLUMN new_col int",
                "\\QUnsupported writer features: [allowColumnDefaults]");
        assertQueryFails(
                "ALTER TABLE allow_column_defaults RENAME COLUMN a TO renamed",
                "\\QUnsupported writer features: [allowColumnDefaults]");
        assertQueryFails(
                "ALTER TABLE allow_column_defaults DROP COLUMN b",
                "\\QUnsupported writer features: [allowColumnDefaults]");
        assertQueryFails(
                "ALTER TABLE allow_column_defaults EXECUTE OPTIMIZE",
                "\\QUnsupported writer features: [allowColumnDefaults]");
        assertQueryFails(
                "ALTER TABLE allow_column_defaults ALTER COLUMN b SET DATA TYPE bigint",
                "This connector does not support setting column types");
        assertQueryFails(
                "COMMENT ON TABLE allow_column_defaults IS 'test comment'",
                "\\QUnsupported writer features: [allowColumnDefaults]");
        assertQueryFails(
                "COMMENT ON COLUMN allow_column_defaults.a IS 'test column comment'",
                "\\QUnsupported writer features: [allowColumnDefaults]");
        assertQueryFails(
                "CALL delta.system.vacuum('tpch', 'allow_column_defaults', '7d')",
                "\\QCannot execute vacuum procedure with [allowColumnDefaults] writer features");
    }

    /**
     * @see databricks154.test_variant_null
     */
    @Test
    void testUnsupportedReaderFeature()
            throws Exception
    {
        String tableName = "test_unsupported_reader_feature_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("databricks154/test_variant_null").toURI()).toPath(), tableLocation);
        Path transactionLog = tableLocation.resolve("_delta_log/00000000000000000000.json");
        Files.writeString(transactionLog, Files.readString(transactionLog).replace("\"variantType-preview\"", "\"variantType-preview\",\"catalogManaged\""));
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertQueryFails("TABLE " + tableName, "\\QTable tpch." + tableName + " requires Delta Lake reader features which are not supported: [catalogManaged]");
        assertQueryFails("DROP TABLE " + tableName, "\\QTable tpch." + tableName + " requires Delta Lake reader features which are not supported: [catalogManaged]");
        assertUpdate("CALL system.unregister_table(CURRENT_SCHEMA, '" + tableName + "')");
    }

    /**
     * @see deltalake.unsupported_reader_version
     */
    @Test
    public void testUnsupportedReaderVersion()
            throws Exception
    {
        String schemaName = "test_unsupported_reader_version_" + randomNameSuffix();
        assertUpdate("CREATE SCHEMA " + schemaName);
        assertUpdate("CREATE TABLE " + schemaName + ".supported (x int)");
        assertUpdate("CREATE VIEW " + schemaName + ".some_view AS SELECT 1 y");
        String tableName = schemaName + ".unsupported";
        Path tableLocation = catalogDir.resolve("unsupported_reader_version_" + randomNameSuffix());
        copyDirectoryContents(new File(Resources.getResource("deltalake/unsupported_reader_version").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table('%s', 'unsupported', '%s')".formatted(schemaName, tableLocation.toUri()));

        String expectedMessage = "Table .*\\.unsupported requires Delta Lake reader version 4 which is not supported";
        assertQueryFails("SELECT * FROM " + tableName, expectedMessage);
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + " (col int)", expectedMessage);

        // Listings of the whole schema read the table schema without checking the reader version
        assertQuery(
                "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = '" + schemaName + "'",
                "VALUES ('supported', 'x'), ('some_view', 'y'), ('unsupported', 'col')");
        assertQuery(
                "SELECT table_name, comment FROM system.metadata.table_comments WHERE catalog_name = CURRENT_CATALOG AND schema_name = '" + schemaName + "'",
                "VALUES ('supported', null), ('some_view', null), ('unsupported', null)");
        // The lookup of a single table goes through the table metadata, which fails and is skipped
        assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = '" + schemaName + "' AND table_name = 'unsupported'");

        // The table cannot be dropped, because it is not known what the unsupported reader version means for the files
        assertQueryFails("DROP TABLE " + tableName, expectedMessage);
        assertQueryFails("DROP SCHEMA " + schemaName + " CASCADE", expectedMessage);
        assertQuery("SHOW TABLES FROM " + schemaName, "VALUES 'supported', 'some_view', 'unsupported'");

        // The same applies when the table also has no columns, or no metadata at all
        Path transactionLog = tableLocation.resolve("_delta_log/00000000000000000000.json");
        String logEntries = Files.readString(transactionLog);
        for (String damagedLogEntries : List.of(
                logEntries.replaceFirst("\\[\\{.*}]", "[]"),
                logEntries.replaceFirst("\\{\"metaData\":.*\n", ""))) {
            assertThat(damagedLogEntries).isNotEqualTo(logEntries);
            Files.writeString(transactionLog, damagedLogEntries);
            assertUpdate("CALL system.flush_metadata_cache(schema_name => '" + schemaName + "', table_name => 'unsupported')");
            assertQueryFails("DROP TABLE " + tableName, expectedMessage);
            assertQueryFails("DROP SCHEMA " + schemaName + " CASCADE", expectedMessage);
        }

        // The same applies when the metadata is in a checkpoint that is missing
        Files.writeString(tableLocation.resolve("_delta_log/_last_checkpoint"), "{\"version\":0,\"size\":1}");
        Files.writeString(
                tableLocation.resolve("_delta_log/00000000000000000001.json"),
                logEntries.lines().filter(line -> line.startsWith("{\"protocol\":")).collect(onlyElement()));
        assertUpdate("CALL system.flush_metadata_cache(schema_name => '" + schemaName + "', table_name => 'unsupported')");
        assertQueryFails("DROP TABLE " + tableName, expectedMessage);
        assertQueryFails("DROP SCHEMA " + schemaName + " CASCADE", expectedMessage);

        // The table can be unregistered, which keeps the files
        assertUpdate("CALL system.unregister_table('" + schemaName + "', 'unsupported')");
        assertQuery("SHOW TABLES FROM " + schemaName, "VALUES 'supported', 'some_view'");
        assertThat(transactionLog).exists();
        assertUpdate("DROP SCHEMA " + schemaName + " CASCADE");
    }

    /**
     * @see deltalake.unsupported_writer_version
     */
    @Test
    public void testUnsupportedWriterVersion()
    {
        assertQueryReturnsEmptyResult("SELECT * FROM unsupported_writer_version");

        assertQueryFails(
                "ALTER TABLE unsupported_writer_version ADD COLUMN new_col int",
                "Table .* requires Delta Lake writer version 8 which is not supported");
        assertQueryFails(
                "COMMENT ON TABLE unsupported_writer_version IS 'test comment'",
                "Table .* requires Delta Lake writer version 8 which is not supported");
        assertQueryFails(
                "COMMENT ON COLUMN unsupported_writer_version.col IS 'test column comment'",
                "Table .* requires Delta Lake writer version 8 which is not supported");
        assertQueryFails(
                "ALTER TABLE unsupported_writer_version EXECUTE OPTIMIZE",
                "Table .* requires Delta Lake writer version 8 which is not supported");
        assertQueryFails(
                "CALL delta.system.vacuum('tpch', 'unsupported_writer_version', '7d')",
                "Cannot execute vacuum procedure with 8 writer version");
    }

    /**
     * @see deltalake.in_commit_timestamp_history_read
     */
    @Test
    public void testReadInCommitTimestampInHistoryTable()
            throws Exception
    {
        String tableName = "in_commit_timestamp_history_read_" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/in_commit_timestamp_history_read").toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 1), (5, 5)");

        // The first two versions commitInfo doesn't contain `inCommitTimestamp`, the value is read from `timestamp` in commitInfo
        // The last two versions commitInfo contain `inCommitTimestamp`, the value is read from it.
        assertQuery("SELECT date_diff('millisecond', TIMESTAMP '1970-01-01 00:00:00 UTC', timestamp) FROM \"%s$history\"".formatted(tableName), "VALUES 1739859668531L, 1739859684775L, 1739859743394L, 1739859755480L");

        Session session = Session.builder(getSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("Asia/Kathmandu"))
                .build();
        assertThat(query(session, "SELECT timestamp FROM \"%s$history\"".formatted(tableName)))
                .matches(
                        """
                        VALUES
                            TIMESTAMP '2025-02-18 06:21:08.531 UTC',
                            TIMESTAMP '2025-02-18 06:21:24.775 UTC',
                            TIMESTAMP '2025-02-18 06:22:23.394 UTC',
                            TIMESTAMP '2025-02-18 06:22:35.480 UTC'
                        """);
    }

    /**
     * @see deltalake.clone_merge
     */
    @Test
    public void testMergeOnClonedTable()
            throws Exception
    {
        testMergeOnClonedTable(
                "deltalake/clone_merge/clone_merge_source",
                "deltalake/clone_merge/clone_merge_cloned",
                "clone_merge_source",
                "spark_catalog.tiny.clone_merge_source");
        testMergeOnClonedTable(
                "deltalake/clone_merge/clone_merge_deletion_vector_source",
                "deltalake/clone_merge/clone_merge_deletion_vector_cloned",
                "clone_merge_deletion_vector_source",
                "spark_catalog.tiny.clone_merge_deletion_vector_source");
    }

    private void testMergeOnClonedTable(String sourceResourceName, String clonedResourceName, String sourceTableDir, String oldSchemaTableName)
            throws Exception
    {
        String sourceTable = sourceTableDir + randomNameSuffix();
        // load source table to a random suffix sub dir of the catalogDir
        Path sourceLocation = catalogDir.resolve("clone_test_dir" + randomNameSuffix()).resolve(sourceTableDir);
        FILE_SYSTEM.createDirectory(Location.of(sourceLocation.toString()));
        copyDirectoryContents(new File(Resources.getResource(sourceResourceName).toURI()).toPath(), sourceLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(sourceTable, sourceLocation.toUri()));

        @Language("SQL") String sourceTableValues =
                """
                VALUES
                (1, 'A', TIMESTAMP '2024-01-01'),
                (2, 'B', TIMESTAMP '2024-01-01'),
                (3, 'C', TIMESTAMP '2024-02-02'),
                (4, 'D', TIMESTAMP '2024-02-02')
                """;

        assertQuery("SELECT * FROM " + sourceTable, sourceTableValues);

        String clonedTable = "test_clone_merge_cloned_" + randomNameSuffix();
        Path cloneTableLocation = sourceLocation.resolveSibling(clonedTable);
        copyDirectoryContents(new File(Resources.getResource(clonedResourceName).toURI()).toPath(), cloneTableLocation);

        String schema = getSession().getSchema().orElseThrow();
        // Replace the fixed s3 prefix with actual(local) absolute path prefix and update reference source
        updateClonedTableDeletionVectorPathPrefixAndSource(cloneTableLocation, "file://" + sourceLocation, oldSchemaTableName, schema + "." + sourceTable);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(clonedTable, cloneTableLocation.toUri()));

        // cloned table without any changes
        assertQuery("SELECT * FROM " + clonedTable, sourceTableValues);

        // update on cloned table
        @Language("SQL") String expectedValuesAfterUpdate =
                """
                VALUES
                (1, 'A', TIMESTAMP '2024-01-01'),
                (2, 'updated', TIMESTAMP '2024-01-01'),
                (3, 'C', TIMESTAMP '2024-02-02'),
                (4, 'updated', TIMESTAMP '2024-02-02')
                """;
        assertUpdate("UPDATE " + clonedTable + " SET v = 'updated' WHERE id IN (2, 4)", 2);
        assertQuery("SELECT * FROM " + clonedTable, expectedValuesAfterUpdate);

        // merge on cloned table, including insert,update,delete
        String mergeSql =
                """
                MERGE INTO %s t
                USING (VALUES (1, 'yyy', TIMESTAMP '2025-01-01'), (2, 'merged', TIMESTAMP '2025-02-02'), (5, 'kkk', TIMESTAMP '2025-03-03')) AS s(id, v, part)
                ON (t.id = s.id)
                WHEN MATCHED AND s.v = 'yyy' THEN DELETE
                WHEN MATCHED THEN UPDATE SET v = s.v
                WHEN NOT MATCHED THEN INSERT (id, v, part) VALUES(s.id, s.v, s.part)
                """.formatted(clonedTable);

        @Language("SQL") String expectedValuesAfterMerge =
                """
                VALUES
                (2, 'merged', TIMESTAMP '2024-01-01'),
                (3, 'C', TIMESTAMP '2024-02-02'),
                (4, 'updated', TIMESTAMP '2024-02-02'),
                (5, 'kkk', TIMESTAMP '2025-03-03')
                """;

        assertUpdate(mergeSql, 3);
        assertQuery("SELECT * FROM " + clonedTable, expectedValuesAfterMerge);

        // source table not change
        assertQuery("SELECT * FROM " + sourceTable, sourceTableValues);
    }

    public static void updateClonedTableDeletionVectorPathPrefixAndSource(Path location, String newPrefix, String oldSchemaTableName, String newSchemaTableName)
            throws IOException
    {
        String oldPrefix = "s3://test-bucket/tiny/clone_merge_deletion_vector_source";
        Pattern pattern = Pattern.compile("(?<=\"(pathOrInlineDv|path)\":\")" + Pattern.quote(oldPrefix));

        Pattern patternForSchemaTableName = Pattern.compile("(?<=\"source\":\")" + Pattern.quote(oldSchemaTableName));

        try (Stream<Path> stream = Files.walk(location)) {
            stream.filter(file -> !Files.isDirectory(file))
                    .filter(file -> file.getFileName().toString().endsWith(".json"))
                    .forEach(file -> {
                        try {
                            String content = Files.readString(file);
                            String newContent = pattern.matcher(content).replaceAll(newPrefix);
                            newContent = patternForSchemaTableName.matcher(newContent).replaceAll("spark_catalog." + newSchemaTableName);

                            if (!content.equals(newContent)) {
                                Files.write(file, newContent.getBytes(StandardCharsets.UTF_8), StandardOpenOption.TRUNCATE_EXISTING);
                            }
                        }
                        catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    });
        }
    }

    private static void rewriteTransactionLog(long version, Path tableLocation, UnaryOperator<String> rewrite)
            throws IOException
    {
        Path logPath = tableLocation.resolve("_delta_log/%020d.json".formatted(version));
        Files.writeString(logPath, rewrite.apply(Files.readString(logPath)));
        // Hadoop's local file system fails the read when the log no longer matches its checksum file
        Files.delete(logPath.resolveSibling("." + logPath.getFileName() + ".crc"));
    }

    /**
     * Adds statistics for the fields of a row column, which other engines, such as Spark, record and Trino does not.
     * The field at position i gets the minimum 10 + i, the maximum 20 + i and the null count i.
     */
    private static void addNestedStatistics(long version, Path tableLocation, String column, List<String> fields)
            throws IOException
    {
        rewriteTransactionLog(version, tableLocation, log -> log
                .replace("\\\"minValues\\\":{", "\\\"minValues\\\":{" + nestedStatistics(column, fields, 10))
                .replace("\\\"maxValues\\\":{", "\\\"maxValues\\\":{" + nestedStatistics(column, fields, 20))
                .replace("\\\"nullCount\\\":{", "\\\"nullCount\\\":{" + nestedStatistics(column, fields, 0)));
    }

    private static String nestedStatistics(String column, List<String> fields, int base)
    {
        return IntStream.range(0, fields.size())
                .mapToObj(i -> "\\\"%s\\\":%s".formatted(fields.get(i), base + i))
                .collect(joining(",", "\\\"%s\\\":{".formatted(column), "},"));
    }

    /**
     * Reads the statistics of each file in a checkpoint, with nested statistics keyed by field name.
     */
    private static Map<String, DeltaLakeJsonFileStatistics> readCheckpointStatistics(long version, Path tableLocation)
            throws IOException
    {
        MetadataEntry metadataEntry = loadLatestMetadataEntry(version, tableLocation);
        ProtocolEntry protocolEntry = loadProtocolEntry(0, tableLocation);
        Map<String, Type> columnTypes = extractSchema(metadataEntry, protocolEntry, TESTING_TYPE_MANAGER).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));
        TrinoInputFile checkpoint = FILE_SYSTEM.newInputFile(Location.of(tableLocation.resolve("_delta_log/%020d.checkpoint.parquet".formatted(version)).toString()));
        CheckpointEntryIterator iterator = new CheckpointEntryIterator(
                checkpoint,
                SESSION,
                checkpoint.length(),
                new CheckpointSchemaManager(TESTING_TYPE_MANAGER),
                TESTING_TYPE_MANAGER,
                Set.of(CheckpointEntryIterator.EntryType.ADD),
                Optional.of(metadataEntry),
                Optional.of(protocolEntry),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.of(alwaysTrue()));
        ImmutableMap.Builder<String, DeltaLakeJsonFileStatistics> statistics = ImmutableMap.builder();
        iterator.forEachRemaining(entry -> {
            if (entry.getAdd() != null) {
                statistics.put(entry.getAdd().getPath(), convertParquetToJsonStatistics(columnTypes, (DeltaLakeParquetFileStatistics) entry.getAdd().getStats().orElseThrow()));
            }
        });
        return statistics.buildOrThrow();
    }

    /**
     * Commits a change to the fields of the last column, a row, as another engine would.
     */
    private static void appendRowFieldsChange(long version, Path tableLocation, Consumer<ArrayNode> changeFields, Map<String, String> configurationChanges)
            throws IOException
    {
        MetadataEntry metadataEntry = loadLatestMetadataEntry(version - 1, tableLocation);
        JsonNode schema = JSON_MAPPER.readTree(metadataEntry.getSchemaString());
        changeFields.accept((ArrayNode) schema.get("fields").get(schema.get("fields").size() - 1).get("type").get("fields"));
        Map<String, Object> metadataJson = ImmutableMap.<String, Object>builder()
                .put("id", metadataEntry.getId())
                .put("format", ImmutableMap.of("provider", "parquet", "options", ImmutableMap.of()))
                .put("schemaString", JSON_MAPPER.writeValueAsString(schema))
                .put("partitionColumns", metadataEntry.getOriginalPartitionColumns())
                .put("configuration", ImmutableMap.<String, String>builder()
                        .putAll(metadataEntry.getConfiguration())
                        .putAll(configurationChanges)
                        .buildKeepingLast())
                .put("createdTime", metadataEntry.getCreatedTime())
                .buildOrThrow();
        Files.writeString(tableLocation.resolve("_delta_log/%020d.json".formatted(version)), JSON_MAPPER.writeValueAsString(ImmutableMap.of("metaData", metadataJson)) + "\n");
    }

    private static List<AddFileEntry> getAddedFiles(long version, Path tableLocation)
            throws IOException
    {
        return getEntriesFromJson(version, tableLocation.resolve("_delta_log").toString()).stream()
                .map(DeltaLakeTransactionLogEntry::getAdd)
                .filter(Objects::nonNull)
                .collect(toImmutableList());
    }

    private Path registerCaseSensitiveTableWithRandomPrefixMetadata(String tableName, boolean randomizeFilePrefixes, int randomPrefixLength)
            throws Exception
    {
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource("deltalake/case_sensitive").toURI()).toPath(), tableLocation);

        Path transactionLog = tableLocation.resolve("_delta_log/00000000000000000000.json");
        String originalTransactionLog = Files.readString(transactionLog);
        String modifiedTransactionLog = originalTransactionLog.replace(
                "\"configuration\":{}",
                "\"configuration\":{\"delta.randomizeFilePrefixes\":\"%s\",\"delta.randomPrefixLength\":\"%s\"}"
                        .formatted(randomizeFilePrefixes, randomPrefixLength));
        assertThat(modifiedTransactionLog).isNotEqualTo(originalTransactionLog);
        Files.writeString(transactionLog, modifiedTransactionLog);

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));
        return tableLocation;
    }

    private static void assertBinaryDataFiles(Path tableLocation, List<AddFileEntry> files)
    {
        assertThat(files).isNotEmpty();
        files.forEach(file -> {
            assertBinaryDataFilePath(file.getPath());
            assertThat(Files.isRegularFile(tableLocation.resolve(file.getPath()))).isTrue();
        });
    }

    private static void assertBinaryDataFilePath(String path)
    {
        String fileName = path.substring(path.lastIndexOf('/') + 1);
        assertThat(path)
                .matches("[01]{4}/[01]{4}/[01]{4}/[01]{8}/[^/]+")
                .isEqualTo(createDataFilePath(fileName));
    }

    private static MetadataEntry loadMetadataEntry(long entryNumber, Path tableLocation)
            throws IOException
    {
        DeltaLakeTransactionLogEntry transactionLog = getEntriesFromJson(entryNumber, tableLocation.resolve("_delta_log").toString()).stream()
                .filter(log -> log.getMetaData() != null)
                .collect(onlyElement());
        return transactionLog.getMetaData();
    }

    @Test
    public void testDeepClonedTableWithCheckpointVersionZero()
            throws Exception
    {
        String resource = "databricks154/clone_checkpoint_version_zero/checkpoint_v2/deep_cloned_table";
        String tableName = "test_deep_cloned_table" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        copyDirectoryContents(new File(Resources.getResource(resource).toURI()).toPath(), tableLocation);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT * FROM " + tableName))
                .matches(
                        """
                        VALUES
                        (1, VARCHAR 'Alice', 25),
                        (2, VARCHAR 'Bob', 30),
                        (3, VARCHAR 'Charlie', 28)
                        """);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testShallowClonedTableWithCheckpointVersionZero()
            throws Exception
    {
        String resource = "databricks154/clone_checkpoint_version_zero/checkpoint_v2/shallow_cloned_table";
        String dataFileResource = "databricks154/clone_checkpoint_version_zero/checkpoint_v2/clone_source/part-00000-d47cc824-9a87-40c6-9e6b-528d933a30f9-c000.snappy.parquet";
        String tableName = "test_shallow_cloned_table" + randomNameSuffix();
        Path tableLocation = catalogDir.resolve(tableName);
        Path dataFilePath = new File(Resources.getResource(dataFileResource).toURI()).toPath();
        Path targetFilePath = tableLocation.resolve("part-00000-d47cc824-9a87-40c6-9e6b-528d933a30f9-c000.snappy.parquet");
        copyDirectoryContents(new File(Resources.getResource(resource).toURI()).toPath(), tableLocation);
        Files.copy(dataFilePath, targetFilePath, REPLACE_EXISTING);
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation.toUri()));

        assertThat(query("SELECT * FROM " + tableName))
                .matches(
                        """
                        VALUES
                        (1, VARCHAR 'Alice', 25),
                        (2, VARCHAR 'Bob', 30),
                        (3, VARCHAR 'Charlie', 28)
                        """);
        assertUpdate("DROP TABLE " + tableName);
    }

    private static ProtocolEntry loadProtocolEntry(long entryNumber, Path tableLocation)
            throws IOException
    {
        DeltaLakeTransactionLogEntry transactionLog = getEntriesFromJson(entryNumber, tableLocation.resolve("_delta_log").toString()).stream()
                .filter(log -> log.getProtocol() != null)
                .collect(onlyElement());
        return transactionLog.getProtocol();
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

    private static List<DeltaLakeTransactionLogEntry> getEntriesFromJson(long entryNumber, String transactionLogDir)
            throws IOException
    {
        return TransactionLogTail.getEntriesFromJson(entryNumber, FILE_SYSTEM.newInputFile(getTransactionLogJsonEntryPath(transactionLogDir, entryNumber)), DEFAULT_TRANSACTION_LOG_MAX_CACHED_SIZE)
                .orElseThrow()
                .getEntriesList(FILE_SYSTEM);
    }
}
