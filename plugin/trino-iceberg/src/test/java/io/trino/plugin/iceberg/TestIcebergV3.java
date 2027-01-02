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
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.HiveMetastore;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.plugin.geospatial.GeoPlugin;
import io.trino.plugin.hive.HivePlugin;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.encryption.DefaultEncryptionManagerFactory;
import io.trino.plugin.iceberg.encryption.EncryptionManagerFactory;
import io.trino.plugin.iceberg.util.IcebergParquetSchemaConverter;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.QueryId;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.variant.Metadata;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.GeometryType;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.ValueArray;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.getOrcFooter;
import static io.trino.plugin.iceberg.IcebergTestUtils.getParquetFileMetadata;
import static io.trino.plugin.iceberg.IcebergTestUtils.getTrinoCatalog;
import static io.trino.plugin.iceberg.util.EqualityDeleteUtils.writeEqualityDeleteForTable;
import static io.trino.plugin.iceberg.util.OrcTypeConverter.ORC_ICEBERG_ID_KEY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.Locale.ENGLISH;
import static java.util.stream.Collectors.joining;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_NAME_MAPPING;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;
import static org.apache.iceberg.TableProperties.PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX;
import static org.apache.iceberg.TableProperties.PARQUET_SHRED_VARIANTS;
import static org.apache.iceberg.TableProperties.SPLIT_SIZE;
import static org.apache.iceberg.encryption.EncryptedFiles.encryptedOutput;
import static org.apache.parquet.schema.LogicalTypeAnnotation.geometryType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestIcebergV3
        extends AbstractTestQueryFramework
{
    private static final List<String> ALL_FILE_FORMATS = List.of("PARQUET", "ORC", "AVRO");
    private static final HadoopTables HADOOP_TABLES = new HadoopTables();

    private HiveMetastore metastore;
    private TrinoFileSystemFactory fileSystemFactory;
    private TrinoCatalog catalog;
    private Path dataDirectory;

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

        queryRunner.installPlugin(new GeoPlugin());
        dataDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");
        dataDirectory.toFile().mkdirs();

        queryRunner.installPlugin(new TestingIcebergPlugin(
                dataDirectory,
                Optional::empty,
                () -> Optional.of(binder -> newOptionalBinder(binder, EncryptionManagerFactory.class)
                        .setBinding()
                        .toInstance(new DefaultEncryptionManagerFactory(Optional.of(new TestingFileMetastoreKeyManagementClient()))))));
        queryRunner.createCatalog(ICEBERG_CATALOG, "iceberg", ImmutableMap.of(
                "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                "iceberg.format-version", "3",
                "iceberg.register-table-procedure.enabled", "true",
                "iceberg.add-files-procedure.enabled", "true",
                "iceberg.hive-catalog-name", "hive",
                "hive.metastore.catalog.dir", dataDirectory.toString(),
                "fs.hadoop.enabled", "true"));

        metastore = getHiveMetastore(queryRunner);
        fileSystemFactory = getFileSystemFactory(queryRunner);
        catalog = getTrinoCatalog(metastore, fileSystemFactory, "iceberg");

        queryRunner.installPlugin(new HivePlugin());
        queryRunner.createCatalog("hive", "hive", ImmutableMap.of(
                "hive.security", "allow-all",
                "hive.metastore", "file",
                // Intentionally share the file metastore directory with Iceberg
                "hive.metastore.catalog.dir", dataDirectory.toString(),
                "fs.hadoop.enabled", "true"));

        queryRunner.execute("CREATE SCHEMA tpch");

        return queryRunner;
    }

    @Test
    void testCreateV3TableAllowed()
    {
        String tableName = "test_create_v3_table_allowed_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (id integer) WITH (format_version = 3)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testUpgradeV2ToV3Allowed()
    {
        try (TestTable table = newTrinoTable("test_upgrade_v2_to_v3", "(id integer) WITH (format_version = 2)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1", 1);

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 3");

            // After upgrade, inserts should continue to work.
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES 1, 2");
        }
    }

    @Test
    void testUpgradeV1ToV3Allowed()
    {
        try (TestTable table = newTrinoTable("test_upgrade_v1_to_v3", "(id integer) WITH (format_version = 1)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1", 1);

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 3");

            // After upgrade, inserts should continue to work.
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES 1, 2");
        }
    }

    @Test
    void testDowngradeV3ToV2Fails()
    {
        try (TestTable table = newTrinoTable("test_downgrade_v3_to_v2", "(id integer) WITH (format_version = 3)")) {
            assertThatThrownBy(() -> getQueryRunner().execute("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 2"))
                    .rootCause()
                    .hasMessageContaining("Cannot downgrade v3 table");
        }
    }

    @Test
    void testDowngradeV3ToV1Fails()
    {
        try (TestTable table = newTrinoTable("test_downgrade_v3_to_v1", "(id integer) WITH (format_version = 3)")) {
            assertThatThrownBy(() -> getQueryRunner().execute("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 1"))
                    .rootCause()
                    .hasMessageContaining("Cannot downgrade v3 table");
        }
    }

    @Test
    void testRowLineageColumnNamesReserved()
    {
        String reservedMessage = "Column name %s is reserved for Iceberg row lineage in format version 3";
        for (String columnName : List.of("_row_id", "_last_updated_sequence_number", "$row_id", "$last_updated_sequence_number")) {
            assertThat(query("CREATE TABLE test_reserved_column_name_" + randomNameSuffix() + " (id integer, \"" + columnName + "\" bigint) WITH (format_version = 3)"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessage(reservedMessage.formatted(columnName));
        }

        String tableName = "test_reserved_column_name_" + randomNameSuffix();
        assertThat(query("CREATE TABLE " + tableName + " WITH (format_version = 3) AS SELECT 1 id, BIGINT '1' _last_updated_sequence_number"))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage(reservedMessage.formatted("_last_updated_sequence_number"));
        assertThat(query("CREATE MATERIALIZED VIEW " + tableName + " WITH (format_version = 3) AS SELECT 1 id, BIGINT '1' \"_RoW_iD\""))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage(reservedMessage.formatted("_RoW_iD"));

        try (TestTable table = newTrinoTable("test_reserved_column_name", "(id integer) WITH (format_version = 3)")) {
            assertThat(query("ALTER TABLE " + table.getName() + " ADD COLUMN _row_id bigint"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessage(reservedMessage.formatted("_row_id"));
            assertThat(query("ALTER TABLE " + table.getName() + " RENAME COLUMN id TO _row_id"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessage(reservedMessage.formatted("_row_id"));
        }

        try (TestTable table = newTrinoTable("test_reserved_column_name", "(id integer) WITH (format_version = 2)")) {
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN \"$row_id\" bigint");
            assertThat(query("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 3"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessage(reservedMessage.formatted("$row_id"));
        }

        // The catalog's default format version is 3, so migrate creates v3 tables
        try (TestTable table = newTrinoTable("hive.tpch.test_reserved_column_name_migrate", "AS SELECT 1 id, BIGINT '1' _row_id")) {
            assertThat(query("CALL iceberg.system.migrate('tpch', '" + table.getName().substring("hive.tpch.".length()) + "')"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessage(reservedMessage.formatted("_row_id"));
            assertQuery("SELECT * FROM " + table.getName(), "VALUES (1, 1)");
        }
    }

    @Test
    void testDeleteV3Table()
    {
        try (TestTable table = newTrinoTable("test_delete_v3", "(id integer) WITH (format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3, 4, 5", 5);

            // First delete - creates initial DV
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 2", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (INTEGER '1'), (INTEGER '3'), (INTEGER '4'), (INTEGER '5')");

            // Second delete - merges with existing DV
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 4", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (INTEGER '1'), (INTEGER '3'), (INTEGER '5')");

            // Third delete - another merge
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 1", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (INTEGER '3'), (INTEGER '5')");
        }
    }

    @Test
    void testUpdateV3Table()
    {
        ALL_FILE_FORMATS.forEach(this::assertUpdateV3Table);
    }

    private void assertUpdateV3Table(String fileFormat)
    {
        try (TestTable table = newTrinoTable("test_update_v3", "(id integer, v varchar) WITH (format = '" + fileFormat + "', format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'a'), (2, 'b')", 2);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 'c'), (4, 'd')", 2);

            // Capture row lineage before update
            long beforeUpdatedRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 2");
            long beforeUnchangedRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 1");
            long beforeUpdatedSequenceNumber = (Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 2");
            long beforeUnchangedSequenceNumber = (Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 1");

            // Keep version read checks in addition to direct before/after row lineage checks.
            BaseTable baseTable = loadTable(table.getName());
            baseTable.refresh();
            long beforeUpdateSnapshotId = baseTable.currentSnapshot().snapshotId();

            assertUpdate("UPDATE " + table.getName() + " SET v = 'bb' WHERE id = 2", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (INTEGER '1', VARCHAR 'a'), (INTEGER '2', VARCHAR 'bb'), (INTEGER '3', VARCHAR 'c'), (INTEGER '4', VARCHAR 'd')");

            long afterFirstUpdateRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 2");
            assertThat(afterFirstUpdateRowId).isEqualTo(beforeUpdatedRowId);
            assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 1")).isEqualTo(beforeUnchangedRowId);
            assertThat((Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 2")).isGreaterThan(beforeUpdatedSequenceNumber);
            assertThat((Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 1")).isEqualTo(beforeUnchangedSequenceNumber);
            long afterFirstUpdateSequenceNumber = (Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 2");

            // Verify row_id is preserved for the updated row
            assertThat(query(
                    """
                    SELECT
                      (SELECT "$row_id" FROM %s WHERE id = 2) =
                      (SELECT "$row_id" FROM %s FOR VERSION AS OF %s WHERE id = 2)
                    """.formatted(table.getName(), table.getName(), beforeUpdateSnapshotId)))
                    .matches("VALUES (BOOLEAN 'true')");

            // Verify non-updated row also preserved its row_id
            assertThat(query(
                    """
                    SELECT
                      (SELECT "$row_id" FROM %s WHERE id = 1) =
                      (SELECT "$row_id" FROM %s FOR VERSION AS OF %s WHERE id = 1)
                    """.formatted(table.getName(), table.getName(), beforeUpdateSnapshotId)))
                    .matches("VALUES (BOOLEAN 'true')");

            // Repeat update on the same row. This regresses if source row_id is not preserved.
            assertUpdate("UPDATE " + table.getName() + " SET v = 'bbb' WHERE id = 2", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (INTEGER '1', VARCHAR 'a'), (INTEGER '2', VARCHAR 'bbb'), (INTEGER '3', VARCHAR 'c'), (INTEGER '4', VARCHAR 'd')");

            long afterSecondUpdateRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 2");
            assertThat(afterSecondUpdateRowId).isEqualTo(afterFirstUpdateRowId);
            assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 1")).isEqualTo(beforeUnchangedRowId);
            assertThat((Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 2")).isGreaterThan(afterFirstUpdateSequenceNumber);
            assertThat((Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 1")).isEqualTo(beforeUnchangedSequenceNumber);
        }
    }

    @Test
    void testPartitionedUpdateV3TablePreservesRowId()
    {
        ALL_FILE_FORMATS.forEach(this::assertPartitionedUpdateV3TablePreservesRowId);
    }

    private void assertPartitionedUpdateV3TablePreservesRowId(String fileFormat)
    {
        try (TestTable table = newTrinoTable("test_partitioned_update_v3", "(name varchar, x bigint) WITH (format = '" + fileFormat + "', format_version = 3, partitioning = ARRAY['x'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('alice', 1), ('bob', 2)", 2);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('carol', 1), ('david', 2)", 2);

            long beforeBobRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE name = 'bob'");
            long beforeAliceRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE name = 'alice'");

            assertUpdate("UPDATE " + table.getName() + " SET name = 'BOB' WHERE name = 'bob'", 1);

            assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE name = 'BOB'")).isEqualTo(beforeBobRowId);
            assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE name = 'alice'")).isEqualTo(beforeAliceRowId);

            assertUpdate("UPDATE " + table.getName() + " SET name = 'BOB1' WHERE name = 'BOB'", 1);
            assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE name = 'BOB1'")).isEqualTo(beforeBobRowId);
        }
    }

    @Test
    void testUpdatePreservesRowIdsOfAvroFileWithMultipleSplits()
    {
        try (TestTable table = newTrinoTable("test_avro_row_ids_multiple_splits", "WITH (format = 'AVRO', format_version = 3) AS SELECT * FROM tpch.tiny.orders WITH NO DATA")) {
            Session singleWriterSession = Session.builder(getSession())
                    .setSystemProperty("task_min_writer_count", "1")
                    .build();
            assertUpdate(singleWriterSession, "INSERT INTO " + table.getName() + " SELECT * FROM tpch.tiny.orders", 15000);
            assertThat(computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\"")).isEqualTo(1L);

            Session smallSplitSession = Session.builder(getSession())
                    .setCatalogSessionProperty(ICEBERG_CATALOG, "max_split_size", "100kB")
                    .build();
            assertThat(computeScalar(smallSplitSession, "SELECT count(DISTINCT \"$row_id\") FROM " + table.getName())).isEqualTo(15000L);
            MaterializedResult rowIds = computeActual(smallSplitSession, "SELECT orderkey, \"$row_id\" FROM " + table.getName());

            assertUpdate(smallSplitSession, "UPDATE " + table.getName() + " SET clerk = 'updated' WHERE custkey <= 100", 1018);
            assertThat(query(smallSplitSession, "SELECT * FROM " + table.getName()))
                    .skippingTypesCheck()
                    .matches("SELECT orderkey, custkey, orderstatus, totalprice, orderdate, orderpriority, IF(custkey <= 100, 'updated', clerk), shippriority, comment FROM tpch.tiny.orders");
            assertEqualsIgnoreOrder(computeActual(smallSplitSession, "SELECT orderkey, \"$row_id\" FROM " + table.getName()).getMaterializedRows(), rowIds.getMaterializedRows());
        }
    }

    @Test
    void testMergeV3Table()
    {
        ALL_FILE_FORMATS.forEach(this::assertMergeV3Table);
    }

    private void assertMergeV3Table(String fileFormat)
    {
        try (TestTable table = newTrinoTable("test_merge_v3", "(id integer, v varchar) WITH (format = '" + fileFormat + "', format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'a'), (2, 'b')", 2);

            // Capture row lineage before merge
            long beforeMergedRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 2");
            long beforeUnchangedRowId = (Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 1");
            long beforeMergedSequenceNumber = (Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 2");
            long beforeUnchangedSequenceNumber = (Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 1");

            // Keep version read checks in addition to direct before/after row lineage checks.
            BaseTable baseTable = loadTable(table.getName());
            baseTable.refresh();
            long beforeMergeSnapshotId = baseTable.currentSnapshot().snapshotId();

            assertUpdate("MERGE INTO " + table.getName() + " t USING (VALUES (2, 'bb')) AS s(id, v) ON (t.id = s.id) WHEN MATCHED THEN UPDATE SET v = s.v", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES (INTEGER '1', VARCHAR 'a'), (INTEGER '2', VARCHAR 'bb')");

            assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 2")).isEqualTo(beforeMergedRowId);
            assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + table.getName() + " WHERE id = 1")).isEqualTo(beforeUnchangedRowId);
            assertThat((Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 2")).isGreaterThan(beforeMergedSequenceNumber);
            assertThat((Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + table.getName() + " WHERE id = 1")).isEqualTo(beforeUnchangedSequenceNumber);

            // Verify row_id is preserved for the merged (updated) row
            assertThat(query(
                    """
                    SELECT
                      (SELECT "$row_id" FROM %s WHERE id = 2) =
                      (SELECT "$row_id" FROM %s FOR VERSION AS OF %s WHERE id = 2)
                    """.formatted(table.getName(), table.getName(), beforeMergeSnapshotId)))
                    .matches("VALUES (BOOLEAN 'true')");

            // Verify non-merged row also preserved its row_id
            assertThat(query(
                    """
                    SELECT
                      (SELECT "$row_id" FROM %s WHERE id = 1) =
                      (SELECT "$row_id" FROM %s FOR VERSION AS OF %s WHERE id = 1)
                    """.formatted(table.getName(), table.getName(), beforeMergeSnapshotId)))
                    .matches("VALUES (BOOLEAN 'true')");
        }
    }

    @Test
    void testOptimizePreservesRowLineage()
    {
        String tableName = "test_optimize_preserves_row_lineage_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, v VARCHAR) WITH (format = 'PARQUET', format_version = 3)");

        // Two inserts to reliably create multiple files so OPTIMIZE actually rewrites something.
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a'), (2, 'b'), (3, 'c')", 3);
        assertUpdate("INSERT INTO " + tableName + " VALUES (4, 'd'), (5, 'e')", 2);

        BaseTable table = loadTable(tableName);
        table.refresh();
        long beforeOptimizeSnapshotId = table.currentSnapshot().snapshotId();

        // Before: row_id materialized (no nulls), unique, and we have > 1 data file.
        assertThat(query(
                """
                SELECT
                  count(*) AS row_count,
                  count_if("$row_id" IS NULL) AS row_id_nulls,
                  count(DISTINCT "$row_id") AS distinct_row_id,
                  count(DISTINCT "$last_updated_sequence_number") AS distinct_last_updated_sequence_number,
                  count(DISTINCT "$path") AS distinct_data_files
                FROM %s FOR VERSION AS OF %s
                """.formatted(tableName, beforeOptimizeSnapshotId)))
                .matches("VALUES (BIGINT '5', BIGINT '0', BIGINT '5', BIGINT '2', BIGINT '2')");

        MaterializedResult beforeOptimizeLineage = computeActual(
                """
                SELECT id, "$row_id", "$last_updated_sequence_number"
                FROM %s FOR VERSION AS OF %s
                ORDER BY id
                """.formatted(tableName, beforeOptimizeSnapshotId));

        // Run OPTIMIZE (threshold large so all our tiny files qualify).
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE optimize (file_size_threshold => '1GB')");

        table.refresh();
        long afterOptimizeSnapshotId = table.currentSnapshot().snapshotId();
        assertThat(afterOptimizeSnapshotId).isNotEqualTo(beforeOptimizeSnapshotId);

        MaterializedResult afterOptimizeLineage = computeActual(
                """
                SELECT id, "$row_id", "$last_updated_sequence_number"
                FROM %s FOR VERSION AS OF %s
                ORDER BY id
                """.formatted(tableName, afterOptimizeSnapshotId));
        assertThat(afterOptimizeLineage.getMaterializedRows()).isEqualTo(beforeOptimizeLineage.getMaterializedRows());

        // After:
        // still 5 rows
        // row_id still unique
        // row lineage preserved ($row_id and $last_updated_sequence_number match before/after)
        assertThat(query(
                """
                SELECT
                  count(*) AS rows,
                  count(DISTINCT a."$row_id") AS distinct_row_id,
                  count(DISTINCT a."$last_updated_sequence_number") AS distinct_last_updated_sequence_number,
                  count_if(b."$path" <> a."$path") AS moved,
                  count_if(b."$row_id" = a."$row_id" AND b."$last_updated_sequence_number" = a."$last_updated_sequence_number") AS lineage_ok
                FROM %s FOR VERSION AS OF %s b
                FULL OUTER JOIN %s FOR VERSION AS OF %s a USING (id)
                """.formatted(tableName, beforeOptimizeSnapshotId, tableName, afterOptimizeSnapshotId)))
                .matches("VALUES (BIGINT '5', BIGINT '5',  BIGINT '2', BIGINT '5', BIGINT '5')");

        // Append again after optimize; existing row_ids should remain stable and new rows get new ids.
        assertUpdate("INSERT INTO " + tableName + " VALUES (6, 'f'), (7, 'g')", 2);

        table.refresh();
        long afterAppendSnapshotId = table.currentSnapshot().snapshotId();

        // Now 7 rows, no null row_ids, and still unique
        assertThat(query(
                """
                SELECT
                  count(*) AS row_count,
                  count_if("$row_id" IS NULL) AS row_id_nulls,
                  count(DISTINCT "$row_id") AS distinct_row_id,
                  count(DISTINCT "$last_updated_sequence_number") AS distinct_last_updated_sequence_number
                FROM %s FOR VERSION AS OF %s
                """.formatted(tableName, afterAppendSnapshotId)))
                .matches("VALUES (BIGINT '7', BIGINT '0', BIGINT '7', BIGINT '3')");

        // Existing rows keep their row_id and LUSN across a pure append.
        assertThat(query(
                """
                SELECT count(*) = count_if(
                  o."$row_id" = n."$row_id" AND
                  o."$last_updated_sequence_number" = n."$last_updated_sequence_number")
                FROM %s FOR VERSION AS OF %s o
                JOIN %s FOR VERSION AS OF %s n USING (id)
                WHERE id <= 5
                """.formatted(tableName, afterOptimizeSnapshotId, tableName, afterAppendSnapshotId)))
                .matches("VALUES (BOOLEAN 'true')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testTimestampNano()
            throws IOException
    {
        String tableName = "test_timestamp_nano_" + randomNameSuffix();

        // Create table with timestamp_nano column using Iceberg API
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "ts_nano", Types.TimestampNanoType.withoutZone()));

        Table table = createV3Table(tableName, schema);

        // Write data with nanosecond precision
        String dataPath = table.location() + "/data/data-" + UUID.randomUUID() + ".parquet";
        try (DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(dataPath))
                .forTable(table)
                .withSpec(table.spec())
                .withPartition(null)
                .createWriterFunc(GenericParquetWriter::create)
                .build()) {
            Record record = GenericRecord.create(schema);
            record.setField("id", 1);
            // 2024-01-15 12:30:45.123456789
            record.setField("ts_nano", LocalDateTime.of(2024, 1, 15, 12, 30, 45, 123456789));
            writer.write(record);
            writer.close();

            table.newFastAppend()
                    .appendFile(writer.toDataFile())
                    .commit();
        }

        assertThat(query("SELECT id, ts_nano FROM " + tableName))
                .matches("VALUES (1, TIMESTAMP '2024-01-15 12:30:45.123456789')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testTrinoTimestampNano()
    {
        for (String format : List.of("PARQUET", "ORC", "AVRO")) {
            String tableName = "test_trino_timestamp_nano_" + randomNameSuffix();
            try {
                assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, ts_nano TIMESTAMP(9)) WITH (format = '" + format + "')");

                // Insert with full nanosecond precision
                assertUpdate("INSERT INTO " + tableName + " VALUES (1, TIMESTAMP '2024-01-15 12:30:45.123456789')", 1);
                assertUpdate("INSERT INTO " + tableName + " VALUES (2, TIMESTAMP '2024-06-30 23:59:59.999999999')", 1);
                assertUpdate("INSERT INTO " + tableName + " VALUES (3, NULL)", 1);

                // Verify data is read back correctly with nanosecond precision preserved
                assertThat(query("SELECT id, ts_nano FROM " + tableName + " ORDER BY id"))
                        .matches("VALUES " +
                                "(INTEGER '1', TIMESTAMP '2024-01-15 12:30:45.123456789'), " +
                                "(INTEGER '2', TIMESTAMP '2024-06-30 23:59:59.999999999'), " +
                                "(INTEGER '3', NULL)");

                // Test that nanosecond precision differences are preserved
                assertUpdate("INSERT INTO " + tableName + " VALUES (4, TIMESTAMP '2024-01-15 12:30:45.123456780')", 1);

                // Verify all rows including the one with different nanosecond precision
                assertThat(query("SELECT id, ts_nano FROM " + tableName + " ORDER BY id"))
                        .matches("VALUES " +
                                "(INTEGER '1', TIMESTAMP '2024-01-15 12:30:45.123456789'), " +
                                "(INTEGER '2', TIMESTAMP '2024-06-30 23:59:59.999999999'), " +
                                "(INTEGER '3', NULL), " +
                                "(INTEGER '4', TIMESTAMP '2024-01-15 12:30:45.123456780')");
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS " + tableName);
            }
        }
    }

    @Test
    void testTimestampNanoPartition()
    {
        try (TestTable table = newTrinoTable("test_nano_partition", "(id INTEGER, x TIMESTAMP(9)) WITH (partitioning = ARRAY['x'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, TIMESTAMP '2022-07-26 12:13:14.123456789')", 1);

            assertThat(query("SELECT x FROM " + table.getName()))
                    .matches("VALUES TIMESTAMP '2022-07-26 12:13:14.123456789'");
            assertThat(query("SELECT 1 FROM " + table.getName() + " WHERE x = TIMESTAMP '2022-07-26 12:13:14.123456789'"))
                    .matches("VALUES 1");
        }
    }

    @Test
    void testTimestampNanoWithTimeZone()
            throws IOException
    {
        String tableName = "test_timestamp_nano_tz_" + randomNameSuffix();

        // Create table with timestamp_nano (with UTC adjustment) column using Iceberg API
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "ts_nano_tz", Types.TimestampNanoType.withZone()));

        Table table = createV3Table(tableName, schema);

        // Write data with nanosecond precision
        String dataPath = table.location() + "/data/data-" + UUID.randomUUID() + ".parquet";
        try (DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(dataPath))
                .forTable(table)
                .withSpec(table.spec())
                .withPartition(null)
                .createWriterFunc(GenericParquetWriter::create)
                .build()) {
            Record record = GenericRecord.create(schema);
            record.setField("id", 1);
            // 2024-01-15 12:30:45.123456789 UTC
            record.setField("ts_nano_tz", OffsetDateTime.of(2024, 1, 15, 12, 30, 45, 123456789, ZoneOffset.UTC));
            writer.write(record);
            writer.close();

            table.newFastAppend()
                    .appendFile(writer.toDataFile())
                    .commit();
        }

        assertThat(query("SELECT id, ts_nano_tz FROM " + tableName))
                .matches("VALUES (1, TIMESTAMP '2024-01-15 12:30:45.123456789 UTC')");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testTrinoTimestampNanoWithTimeZone()
    {
        for (String format : List.of("PARQUET", "ORC", "AVRO")) {
            String tableName = "test_trino_timestamp_nano_tz_" + randomNameSuffix();
            try {
                assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, ts_nano_tz TIMESTAMP(9) WITH TIME ZONE) WITH (format = '" + format + "')");

                // Insert with full nanosecond precision
                assertUpdate("INSERT INTO " + tableName + " VALUES (1, TIMESTAMP '2024-01-15 12:30:45.123456789 UTC')", 1);
                assertUpdate("INSERT INTO " + tableName + " VALUES (2, TIMESTAMP '2024-06-30 23:59:59.999999999 UTC')", 1);
                assertUpdate("INSERT INTO " + tableName + " VALUES (3, NULL)", 1);
                // Insert with non-UTC timezone - should be normalized to UTC when read back
                assertUpdate("INSERT INTO " + tableName + " VALUES (4, TIMESTAMP '2024-01-15 18:00:45.123456789 +05:30')", 1);

                // Verify data is read back correctly with nanosecond precision preserved
                // Note: row 4 was inserted as +05:30 but reads back as UTC
                assertThat(query("SELECT id, ts_nano_tz FROM " + tableName + " ORDER BY id"))
                        .matches("VALUES " +
                                "(INTEGER '1', TIMESTAMP '2024-01-15 12:30:45.123456789 UTC'), " +
                                "(INTEGER '2', TIMESTAMP '2024-06-30 23:59:59.999999999 UTC'), " +
                                "(INTEGER '3', NULL), " +
                                "(INTEGER '4', TIMESTAMP '2024-01-15 12:30:45.123456789 UTC')");

                // Test that nanosecond precision differences are preserved
                assertUpdate("INSERT INTO " + tableName + " VALUES (5, TIMESTAMP '2024-01-15 12:30:45.123456780 UTC')", 1);

                // Verify all rows including the one with different nanosecond precision
                assertThat(query("SELECT id, ts_nano_tz FROM " + tableName + " ORDER BY id"))
                        .matches("VALUES " +
                                "(INTEGER '1', TIMESTAMP '2024-01-15 12:30:45.123456789 UTC'), " +
                                "(INTEGER '2', TIMESTAMP '2024-06-30 23:59:59.999999999 UTC'), " +
                                "(INTEGER '3', NULL), " +
                                "(INTEGER '4', TIMESTAMP '2024-01-15 12:30:45.123456789 UTC'), " +
                                "(INTEGER '5', TIMESTAMP '2024-01-15 12:30:45.123456780 UTC')");
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS " + tableName);
            }
        }
    }

    @Test
    void testV3RejectsAddFilesProcedure()
    {
        String tableName = "add_files_target_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (x integer) WITH (format = 'ORC')");

        assertThat(query("ALTER TABLE " + tableName + " EXECUTE add_files(location => 'file:///tmp', format => 'ORC')"))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("ADD_FILES is not supported for Iceberg table format version > 2.");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testV3RejectsAddFilesFromTableProcedure()
    {
        String tableName = "add_files_from_table_target_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (x integer) WITH (format = 'ORC')");

        assertThat(query("ALTER TABLE " + tableName + " EXECUTE add_files_from_table(schema_name => 'tpch', table_name => 'non_existent')"))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("ADD_FILES_FROM_TABLE is not supported for Iceberg table format version > 2.");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testV3InitialDefault()
    {
        // Create a data file with only 'id' column
        String tableName = "v3_defaults_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER) WITH (format = 'ORC')");
        assertUpdate("INSERT INTO " + tableName + " VALUES 1", 1);

        // Add a value column (missing from file, has initial-default)
        loadTable(tableName).updateSchema()
                .addColumn("value", Types.IntegerType.get(), Expressions.lit(42))
                .commit();

        // The 'value' column is missing from the data file, so it should return the initial-default (42)
        assertQuery("SELECT id, value FROM " + tableName, "VALUES (1, 42)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable("v3_nested_defaults", "(id INTEGER, meta ROW(k INTEGER)) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate("INSERT INTO " + name + " VALUES (0, NULL), (1, ROW(10)), (2, ROW(20))", 3);
            loadTable(name).updateSchema()
                    .addColumn("def_col", Types.IntegerType.get(), Expressions.lit(42))
                    .addColumn("meta", "extra", Types.IntegerType.get(), Expressions.lit(77))
                    .commit();
            loadTable(name).updateSchema()
                    .updateColumnDefault("meta.extra", Expressions.lit(91))
                    .commit();
            assertUpdate("INSERT INTO " + name + " VALUES (3, ROW(30, 100), 100), (4, ROW(40, NULL), NULL)", 2);

            for (Session session : projectionSessions()) {
                assertQuery(
                        session,
                        "SELECT id, def_col, meta.extra FROM " + name,
                        "VALUES (0, 42, NULL), (1, 42, 77), (2, 42, 77), (3, 100, 100), (4, NULL, NULL)");
                assertQuery(
                        session,
                        "SELECT id, meta.k, meta.extra FROM " + name,
                        "VALUES (0, NULL, NULL), (1, 10, 77), (2, 20, 77), (3, 30, 100), (4, 40, NULL)");
                assertQuery(session, "SELECT id, meta.extra FROM " + name + " WHERE meta.extra = 77", "VALUES (1, 77), (2, 77)");
                assertQuery(session, "SELECT id, meta.extra FROM " + name + " WHERE meta.extra IS NULL", "VALUES (0, NULL), (4, NULL)");
                assertThat(query(session, "SELECT id, meta FROM " + name))
                        .matches(
                                """
                                VALUES
                                    (0, CAST(NULL AS ROW(k integer, extra integer))),
                                    (1, CAST(ROW(10, 77) AS ROW(k integer, extra integer))),
                                    (2, CAST(ROW(20, 77) AS ROW(k integer, extra integer))),
                                    (3, CAST(ROW(30, 100) AS ROW(k integer, extra integer))),
                                    (4, CAST(ROW(40, NULL) AS ROW(k integer, extra integer)))
                                """);
                assertThat(query(session, "SELECT meta, meta.extra FROM " + name + " WHERE meta.extra = 77"))
                        .matches("VALUES (CAST(ROW(10, 77) AS ROW(k integer, extra integer)), 77), (CAST(ROW(20, 77) AS ROW(k integer, extra integer)), 77)");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructMultipleBranchesInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_branches",
                "(id INTEGER, meta ROW(a ROW(k INTEGER), b ROW(k INTEGER))) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate("INSERT INTO " + name + " VALUES (1, ROW(ROW(1), NULL)), (2, ROW(NULL, ROW(2))), (3, NULL)", 3);
            loadTable(name).updateSchema()
                    .addColumn("meta.a", "x", Types.IntegerType.get(), Expressions.lit(77))
                    .addColumn("meta.b", "y", Types.IntegerType.get(), Expressions.lit(88))
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(session, "SELECT id, meta.a.x, meta.b.y FROM " + name, "VALUES (1, 77, NULL), (2, NULL, 88), (3, NULL, NULL)");
                assertQuery(session, "SELECT id, meta.a.k, meta.b.y FROM " + name, "VALUES (1, 1, NULL), (2, NULL, 88), (3, NULL, NULL)");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructDeletedFieldsInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_deleted",
                "(id INTEGER, meta ROW(old INTEGER, k INTEGER, details ROW(old DATE))) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate(
                    """
                    INSERT INTO %s VALUES
                        (1, ROW(1, 2, ROW(DATE '2024-01-01'))),
                        (2, ROW(2, 3, ROW(NULL))),
                        (3, ROW(3, 4, NULL)),
                        (4, NULL)
                    """.formatted(name),
                    4);
            loadTable(name).updateSchema()
                    .deleteColumn("meta.old")
                    .addColumn("meta", "x", Types.IntegerType.get(), Expressions.lit(77))
                    .deleteColumn("meta.details.old")
                    .addColumn("meta.details", "y", Types.IntegerType.get(), Expressions.lit(88))
                    .addColumn("meta.details", "z", Types.IntegerType.get())
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(session, "SELECT id, meta.x FROM " + name, "VALUES (1, 77), (2, 77), (3, 77), (4, NULL)");
                assertQuery(session, "SELECT id, meta.details.y FROM " + name, "VALUES (1, 88), (2, 88), (3, NULL), (4, NULL)");
                assertQuery(
                        session,
                        "SELECT id, meta.k, meta.details.y, meta.x FROM " + name,
                        "VALUES (1, 2, 88, 77), (2, 3, 88, 77), (3, 4, NULL, 77), (4, NULL, NULL, NULL)");
                assertThat(query(session, "SELECT id, meta.details FROM " + name))
                        .matches(
                                """
                                SELECT id, CAST(details AS ROW(y INTEGER, z INTEGER))
                                FROM (VALUES (1, ROW(88, NULL)), (2, ROW(88, NULL)), (3, NULL), (4, NULL)) t(id, details)
                                """);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructOnlyChildInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_only_child",
                "(id INTEGER, a ROW(items ARRAY(INTEGER)), b ROW(tags MAP(VARCHAR, INTEGER)), c ROW(old INTEGER)) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate(
                    """
                    INSERT INTO %s VALUES
                        (1, ROW(ARRAY[1, 2]), ROW(MAP(ARRAY['a'], ARRAY[1])), ROW(1)),
                        (2, ROW(ARRAY[]), ROW(MAP()), ROW(NULL)),
                        (3, ROW(NULL), ROW(NULL), NULL),
                        (4, NULL, NULL, NULL)
                    """.formatted(name),
                    4);
            Table icebergTable = loadTable(name);
            icebergTable.updateSchema()
                    .addColumn("a", "x", Types.IntegerType.get(), Expressions.lit(77))
                    .addColumn("b", "y", Types.IntegerType.get(), Expressions.lit(88))
                    .addColumn("c", "z", Types.IntegerType.get(), Expressions.lit(99))
                    .commit();

            String sql = "SELECT id, a.x, b.y, c.z FROM " + name;
            String expected = "VALUES (1, 77, 88, 99), (2, 77, 88, 99), (3, 77, 88, NULL), (4, NULL, NULL, NULL)";
            for (Session session : projectionSessions()) {
                assertQuery(session, sql, expected);
            }

            // No field in the current structs remains in the original file.
            icebergTable.updateSchema()
                    .deleteColumn("a.items")
                    .deleteColumn("b.tags")
                    .deleteColumn("c.old")
                    .commit();
            for (Session session : projectionSessions()) {
                assertQuery(session, sql, expected);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructComplexSiblingsInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_complex_siblings",
                "(id INTEGER, meta ROW(k INTEGER, items ARRAY(INTEGER), tags MAP(VARCHAR, INTEGER))) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate("INSERT INTO " + name + " VALUES (1, ROW(1, ARRAY[2], MAP(ARRAY['a'], ARRAY[3]))), (2, NULL)", 2);
            loadTable(name).updateSchema()
                    .addColumn("meta", "x", Types.IntegerType.get(), Expressions.lit(77))
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(session, "SELECT id, meta.x, meta.items[1], meta.tags['a'] FROM " + name, "VALUES (1, 77, 2, 3), (2, NULL, NULL, NULL)");
                assertQuery(session, "SELECT id, meta.items[1], meta.x FROM " + name, "VALUES (1, 2, 77), (2, NULL, NULL)");
                assertQuery(session, "SELECT id, meta.tags['a'], meta.x FROM " + name, "VALUES (1, 3, 77), (2, NULL, NULL)");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructMissingAncestorInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable("v3_nested_missing", "(id INTEGER, meta ROW(k INTEGER)) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate("INSERT INTO " + name + " VALUES (1, ROW(10))", 1);
            Types.StructType details = Types.StructType.of(Types.NestedField.optional("extra")
                    .withId(100)
                    .ofType(Types.IntegerType.get())
                    .withInitialDefault(Expressions.lit(77))
                    .build());
            loadTable(name).updateSchema()
                    .addColumn("meta", "details", details)
                    .addColumn("added", details)
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(session, "SELECT id, meta.details.extra, added.extra, meta.details IS NULL, added IS NULL FROM " + name, "VALUES (1, NULL, NULL, true, true)");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructInCollectionsInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_collections",
                "(id INTEGER, items ARRAY(ROW(k INTEGER)), tags MAP(VARCHAR, ROW(k INTEGER))) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate(
                    """
                    INSERT INTO %s VALUES
                        (1, ARRAY[ROW(1), NULL, ROW(NULL)], MAP(ARRAY['a', 'b'], ARRAY[ROW(2), NULL])),
                        (2, ARRAY[], MAP()),
                        (3, NULL, NULL)
                    """.formatted(name),
                    3);
            loadTable(name).updateSchema()
                    .addColumn("items.element", "x", Types.IntegerType.get(), Expressions.lit(77))
                    .addColumn("tags.value", "y", Types.IntegerType.get(), Expressions.lit(88))
                    .deleteColumn("tags.value.k")
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(session, "SELECT id, cardinality(items), cardinality(tags) FROM " + name, "VALUES (1, 3, 2), (2, 0, 0), (3, NULL, NULL)");
                assertQuery(
                        session,
                        "SELECT items[1].k, items[1].x, items[2] IS NULL, items[2].x, items[3].x, tags['a'].y, tags['b'] IS NULL, tags['b'].y FROM " + name + " WHERE id = 1",
                        "VALUES (1, 77, true, NULL, 77, 88, true, NULL)");
            }
        }
    }

    @Test
    void testV3NestedStructRequiredParquetParent()
            throws IOException
    {
        String name = "v3_required_struct_" + randomNameSuffix();
        Types.StructType meta = Types.StructType.of(Types.NestedField.optional(2, "old", Types.IntegerType.get()));
        Table table = createV3Table(name, new Schema(Types.NestedField.required(1, "meta", meta)));
        try {
            Record record = GenericRecord.create(table.schema());
            record.setField("meta", GenericRecord.create(meta));
            appendDataFile(table, FileFormat.PARQUET, List.of(record, record, record), null);
            table.updateSchema()
                    .addColumn("meta", "x", Types.IntegerType.get(), Expressions.lit(77))
                    .addColumn("meta", "y", Types.IntegerType.get(), Expressions.lit(88))
                    .deleteColumn("meta.old")
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(session, "SELECT meta.y, meta.x FROM " + name, "VALUES (88, 77), (88, 77), (88, 77)");
            }
        }
        finally {
            catalog.dropTable(SESSION, new SchemaTableName("tpch", name));
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructSiblingWithAbsentSubfieldInitialDefault(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_absent_sibling",
                "(id INTEGER, meta ROW(inner_struct ROW(k INTEGER))) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate("INSERT INTO %s VALUES (1, ROW(ROW(10))), (2, ROW(NULL)), (3, NULL)".formatted(name), 3);
            loadTable(name).updateSchema()
                    .addColumn("meta", "x", Types.IntegerType.get(), Expressions.lit(77))
                    .addColumn("meta.inner_struct", "y", Types.IntegerType.get())
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(
                        session,
                        "SELECT id, meta.x, meta.inner_struct.y FROM " + name,
                        "VALUES (1, 77, NULL), (2, 77, NULL), (3, NULL, NULL)");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testV3NestedStructDefaultWithAbsentNestedSubfield(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_default_absent_sub",
                "(id INTEGER, meta ROW(k INTEGER, details ROW(sub ROW(a INTEGER)))) WITH (format = '%s')".formatted(format))) {
            String name = table.getName();
            assertUpdate(
                    "INSERT INTO %s VALUES (1, ROW(10, ROW(ROW(100)))), (2, ROW(20, ROW(NULL))), (3, ROW(30, NULL)), (4, NULL)".formatted(name),
                    4);
            loadTable(name).updateSchema()
                    .addColumn("meta.details", "y", Types.IntegerType.get(), Expressions.lit(77))
                    .addColumn("meta.details.sub", "z", Types.IntegerType.get())
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(
                        session,
                        "SELECT id, meta.k, meta.details.y, meta.details.sub.z FROM " + name,
                        "VALUES (1, 10, 77, NULL), (2, 20, 77, NULL), (3, 30, NULL, NULL), (4, NULL, NULL, NULL)");
            }
        }
    }

    @Test
    void testV3NestedStructDroppedParquetLogicalTypes()
    {
        try (TestTable table = newTrinoTable(
                "v3_nested_dropped_types",
                "(id INTEGER, a ROW(d DECIMAL(9, 2)), b ROW(t TIMESTAMP(6)), c ROW(nested ROW(s VARCHAR, i INTEGER)), g ROW(geom GEOMETRY)) WITH (format = 'PARQUET')")) {
            String name = table.getName();
            assertUpdate(
                    """
                    INSERT INTO %s VALUES
                        (1, ROW(DECIMAL '1.23'), ROW(TIMESTAMP '2020-01-01 00:00:00'), ROW(ROW('abc', 10)), ROW(ST_Point(1, 2))),
                        (2, ROW(NULL), ROW(NULL), ROW(NULL), ROW(NULL)),
                        (3, NULL, NULL, NULL, NULL)
                    """.formatted(name),
                    3);
            loadTable(name).updateSchema()
                    .addColumn("a", "x", Types.StringType.get(), Expressions.lit("new"))
                    .addColumn("b", "y", Types.LongType.get(), Expressions.lit(42L))
                    .addColumn("c", "z", Types.BooleanType.get(), Expressions.lit(true))
                    .addColumn("g", "w", Types.IntegerType.get(), Expressions.lit(99))
                    .deleteColumn("a.d")
                    .deleteColumn("b.t")
                    .deleteColumn("c.nested")
                    .deleteColumn("g.geom")
                    .commit();

            for (Session session : projectionSessions()) {
                assertQuery(
                        session,
                        "SELECT id, a.x, b.y, c.z, g.w, \"$row_id\" FROM " + name,
                        "VALUES (1, 'new', 42, true, 99, 0), (2, 'new', 42, true, 99, 1), (3, NULL, NULL, NULL, NULL, 2)");
            }
        }
    }

    private List<Session> projectionSessions()
    {
        return Stream.of(true, false)
                .map(enabled -> Session.builder(getSession())
                        .setCatalogSessionProperty(ICEBERG_CATALOG, "projection_pushdown_enabled", enabled.toString())
                        .build())
                .collect(toImmutableList());
    }

    @Test
    void testV3WriteDefault()
    {
        // Create a data file with only 'id' column
        String temp = "tmp_v3_write_defaults_src_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + temp + " (id INTEGER) WITH (format = 'ORC')");
        assertUpdate("INSERT INTO " + temp + " VALUES 1", 1);

        // Create a v3 table with a column that has write-default (but not initial-default)
        // Note: write-default is used for INSERT, initial-default is used for reading missing columns
        String tableName = "v3_write_defaults_" + randomNameSuffix();
        Schema schemaWithWriteDefault = new Schema(
                Types.NestedField.optional("id")
                        .withId(1)
                        .ofType(Types.IntegerType.get())
                        .build(),
                Types.NestedField.optional("value")
                        .withId(2)
                        .ofType(Types.IntegerType.get())
                        .withWriteDefault(Expressions.lit(99))
                        .build());
        createV3Table(tableName, schemaWithWriteDefault);

        BaseTable tempTable = loadTable(temp);
        loadTable(tableName).newFastAppend()
                .appendFile(getOnlyElement(SnapshotChanges.builderFor(tempTable).build().addedDataFiles()))
                .commit();

        // The 'value' column is missing from the data file and has no initial-default, so it should return NULL
        // (write-default is only used for INSERT, not for reading missing columns)
        assertQuery("SELECT id, value FROM " + tableName, "VALUES (1, NULL)");

        assertUpdate("DROP TABLE " + tableName);
        assertUpdate("DROP TABLE " + temp);
    }

    @Test
    void testWriteDefaultOnInsert()
    {
        String tableName = "test_write_default_insert_" + randomNameSuffix();

        // Create a v3 table with write-default on column 'b'
        Schema schemaWithWriteDefault = new Schema(
                Types.NestedField.optional("a")
                        .withId(1)
                        .ofType(Types.IntegerType.get())
                        .build(),
                Types.NestedField.optional("b")
                        .withId(2)
                        .ofType(Types.IntegerType.get())
                        .withWriteDefault(Expressions.lit(42))
                        .build());
        createV3Table(tableName, schemaWithWriteDefault);

        // Verify SHOW CREATE TABLE shows DEFAULT
        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                .contains("b integer DEFAULT 42");

        // Insert without column b should use write-default
        assertUpdate("INSERT INTO " + tableName + " (a) VALUES (1)", 1);
        assertQuery("SELECT a, b FROM " + tableName, "VALUES (1, 42)");

        // Insert with explicit column b should use the provided value
        assertUpdate("INSERT INTO " + tableName + " (a, b) VALUES (2, 100)", 1);
        assertQuery("SELECT a, b FROM " + tableName + " WHERE a = 2", "VALUES (2, 100)");

        // Explicit NULL should write NULL, not default
        assertUpdate("INSERT INTO " + tableName + " (a, b) VALUES (3, NULL)", 1);
        assertQuery("SELECT a, b FROM " + tableName + " WHERE a = 3", "VALUES (3, NULL)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testCreateTableWithDefault()
    {
        String tableName = "test_create_table_with_default_" + randomNameSuffix();

        // Create a v3 table with DEFAULT values using Trino DDL
        assertUpdate("CREATE TABLE " + tableName + " (" +
                "id INTEGER, " +
                "int_col INTEGER DEFAULT 42, " +
                "varchar_col VARCHAR DEFAULT 'hello', " +
                "double_col DOUBLE DEFAULT 3.14" +
                ") WITH (format_version = 3)");

        // Verify SHOW CREATE TABLE shows the defaults
        String showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).contains("int_col integer DEFAULT 42");
        assertThat(showCreate).contains("varchar_col varchar DEFAULT 'hello'");
        assertThat(showCreate).contains("double_col double DEFAULT DOUBLE '3.14'");

        // Insert without default columns - should use defaults
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (1)", 1);
        assertQuery("SELECT id, int_col, varchar_col, double_col FROM " + tableName,
                "VALUES (1, 42, 'hello', 3.14)");

        // Insert with explicit values
        assertUpdate("INSERT INTO " + tableName + " (id, int_col, varchar_col, double_col) VALUES (2, 100, 'world', 2.71)", 1);
        assertQuery("SELECT id, int_col, varchar_col, double_col FROM " + tableName + " WHERE id = 2",
                "VALUES (2, 100, 'world', 2.71)");

        // Insert with explicit NULL
        assertUpdate("INSERT INTO " + tableName + " (id, int_col) VALUES (3, NULL)", 1);
        assertQuery("SELECT id, int_col FROM " + tableName + " WHERE id = 3",
                "VALUES (3, NULL)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testAddColumnWithDefault()
    {
        String tableName = "test_add_column_with_default_" + randomNameSuffix();

        // Create a v3 table and insert initial data
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER) WITH (format_version = 3)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1), (2)", 2);

        // Add a column with default
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN new_col INTEGER DEFAULT 99");

        // Verify SHOW CREATE TABLE shows the default
        String showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).contains("new_col integer DEFAULT 99");

        // Existing rows should see the initial-default (99) for the new column
        assertQuery("SELECT id, new_col FROM " + tableName + " ORDER BY id",
                "VALUES (1, 99), (2, 99)");

        // Insert new row without specifying new_col - should use write-default
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (3)", 1);
        assertQuery("SELECT id, new_col FROM " + tableName + " WHERE id = 3",
                "VALUES (3, 99)");

        // Insert with explicit value
        assertUpdate("INSERT INTO " + tableName + " (id, new_col) VALUES (4, 200)", 1);
        assertQuery("SELECT id, new_col FROM " + tableName + " WHERE id = 4",
                "VALUES (4, 200)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testCreateTableWithDefaultVariousTypes()
    {
        String tableName = "test_create_table_default_types_" + randomNameSuffix();

        // Create a v3 table with various types of default values
        // Covers: BOOLEAN, BIGINT, REAL, DECIMAL, DATE, TIME, TIMESTAMP, UUID, VARBINARY
        assertUpdate("CREATE TABLE " + tableName + " (" +
                "id INTEGER, " +
                "bool_col BOOLEAN DEFAULT true, " +
                "bigint_col BIGINT DEFAULT 9223372036854775807, " +
                "real_col REAL DEFAULT 1.5, " +
                "decimal_col DECIMAL(10,2) DEFAULT 123.45, " +
                "date_col DATE DEFAULT DATE '2020-06-15', " +
                "time_col TIME(6) DEFAULT TIME '12:34:56.123456', " +
                "timestamp_col TIMESTAMP(6) DEFAULT TIMESTAMP '2020-06-15 12:34:56.123456', " +
                "uuid_col UUID DEFAULT UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', " +
                "binary_col VARBINARY DEFAULT X'48454C4C4F'" +
                ") WITH (format_version = 3)");

        // Verify SHOW CREATE TABLE displays the defaults correctly
        String showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).contains("bool_col boolean DEFAULT true");
        assertThat(showCreate).contains("bigint_col bigint DEFAULT 9223372036854775807");
        assertThat(showCreate).contains("real_col real DEFAULT REAL '1.5'");
        assertThat(showCreate).contains("decimal_col decimal(10, 2) DEFAULT DECIMAL '123.45'");
        assertThat(showCreate).contains("date_col date DEFAULT DATE '2020-06-15'");
        assertThat(showCreate).contains("time_col time(6) DEFAULT TIME '12:34:56.123456'");
        assertThat(showCreate).contains("timestamp_col timestamp(6) DEFAULT TIMESTAMP '2020-06-15 12:34:56.123456'");
        assertThat(showCreate).contains("uuid_col uuid DEFAULT UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'");
        assertThat(showCreate).contains("binary_col varbinary DEFAULT X'48454C4C4F'");

        // Insert without default columns
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (1)", 1);

        // Verify all defaults are applied
        assertQuery(
                "SELECT id, bool_col, bigint_col, real_col, decimal_col, date_col, time_col, timestamp_col, uuid_col, binary_col FROM " + tableName,
                "SELECT " +
                        "CAST(1 AS INTEGER), " +
                        "true, " +
                        "9223372036854775807, " +
                        "CAST(1.5 AS REAL), " +
                        "CAST(123.45 AS DECIMAL(10,2)), " +
                        "DATE '2020-06-15', " +
                        "TIME '12:34:56.123456', " +
                        "TIMESTAMP '2020-06-15 12:34:56.123456', " +
                        "UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', " +
                        "X'48454C4C4F'");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testCreateTableWithDefaultNull()
    {
        String tableName = "test_default_null_" + randomNameSuffix();

        // Create table with DEFAULT NULL - this should be allowed
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, value INTEGER DEFAULT NULL) WITH (format_version = 3)");

        // Insert without value column
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (1)", 1);
        assertQuery("SELECT id, value FROM " + tableName, "VALUES (1, NULL)");

        // Insert with explicit value
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 42)", 1);
        assertQuery("SELECT id, value FROM " + tableName + " WHERE id = 2", "VALUES (2, 42)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testAlterColumnSetDefault()
    {
        String tableName = "test_alter_column_set_default_" + randomNameSuffix();

        // Create a v3 table without default values
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, value INTEGER) WITH (format_version = 3)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10)", 1);

        // Initially no default on 'value' column
        String showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).doesNotContain("DEFAULT");

        // Set a default value on 'value' column
        assertUpdate("ALTER TABLE " + tableName + " ALTER COLUMN value SET DEFAULT 42");

        // Verify SHOW CREATE TABLE shows the new default
        showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).contains("value integer DEFAULT 42");

        // Insert without 'value' - should now use the new default
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (2)", 1);
        assertQuery("SELECT id, value FROM " + tableName + " WHERE id = 2", "VALUES (2, 42)");

        // Change the default to a different value
        assertUpdate("ALTER TABLE " + tableName + " ALTER COLUMN value SET DEFAULT 100");

        showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).contains("value integer DEFAULT 100");

        // Insert should use the new default
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (3)", 1);
        assertQuery("SELECT id, value FROM " + tableName + " WHERE id = 3", "VALUES (3, 100)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testAlterColumnDropDefault()
    {
        String tableName = "test_alter_column_drop_default_" + randomNameSuffix();

        // Create a v3 table with a default value
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, value INTEGER DEFAULT 42) WITH (format_version = 3)");

        // Verify default is present
        String showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).contains("value integer DEFAULT 42");

        // Insert without 'value' - should use the default
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (1)", 1);
        assertQuery("SELECT id, value FROM " + tableName + " WHERE id = 1", "VALUES (1, 42)");

        // Drop the default value
        assertUpdate("ALTER TABLE " + tableName + " ALTER COLUMN value DROP DEFAULT");

        // Verify default is no longer shown
        showCreate = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(showCreate).doesNotContain("DEFAULT");

        // Insert without 'value' - should now use NULL (no default)
        assertUpdate("INSERT INTO " + tableName + " (id) VALUES (2)", 1);
        assertQuery("SELECT id, value FROM " + tableName + " WHERE id = 2", "VALUES (2, NULL)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testV3InsertProducesRowLineageMetadata()
    {
        ALL_FILE_FORMATS.forEach(this::assertV3InsertProducesRowLineageMetadata);
    }

    private void assertV3InsertProducesRowLineageMetadata(String fileFormat)
    {
        String tableName = "test_v3_insert_lineage_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, v VARCHAR) WITH (format = '" + fileFormat + "', format_version = 3)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a'), (2, 'b'), (3, 'c')", 3);

        // Validate metadata-level invariants (existing coverage)
        BaseTable table = loadTable(tableName);
        table.refresh();

        Snapshot snapshot = table.currentSnapshot();
        assertThat(snapshot).isNotNull();

        TableMetadata metadata = table.operations().current();
        assertThat(metadata.formatVersion()).isEqualTo(3);
        assertThat(metadata.nextRowId()).isGreaterThan(0L);

        int fileCount = 0;
        long totalRecords = 0;
        Long expectedLastUpdatedSequenceNumber = null;

        for (DataFile file : SnapshotChanges.builderFor(table).build().addedDataFiles()) {
            fileCount++;
            totalRecords += file.recordCount();

            // These are the lineage inputs Iceberg uses to materialize $row_id and $last_updated_sequence_number.
            assertThat(file.firstRowId()).as("data file firstRowId must be set in v3").isNotNull();
            Long dataSequenceNumber = file.dataSequenceNumber();
            assertThat(dataSequenceNumber).as("data file dataSequenceNumber must be set").isNotNull();
            if (expectedLastUpdatedSequenceNumber == null) {
                expectedLastUpdatedSequenceNumber = dataSequenceNumber;
            }
            else {
                assertThat(dataSequenceNumber).as("all added data files should have same dataSequenceNumber").isEqualTo(expectedLastUpdatedSequenceNumber);
            }
        }

        assertThat(fileCount).isGreaterThan(0);
        assertThat(totalRecords).isEqualTo(3);
        assertThat(expectedLastUpdatedSequenceNumber).isNotNull();

        assertThat(query("SELECT \"$row_id\" FROM " + tableName))
                .matches("VALUES (BIGINT '0'), (BIGINT '1'), (BIGINT '2')");

        assertQuery(
                "SELECT id, \"$last_updated_sequence_number\" FROM " + tableName + " ORDER BY id",
                "VALUES (1, %d), (2, %d), (3, %d)".formatted(
                        expectedLastUpdatedSequenceNumber,
                        expectedLastUpdatedSequenceNumber,
                        expectedLastUpdatedSequenceNumber));
        assertQuery(
                "SELECT id FROM " + tableName + " WHERE \"$row_id\" = BIGINT '1' AND \"$last_updated_sequence_number\" = BIGINT '%s'"
                        .formatted(expectedLastUpdatedSequenceNumber),
                "VALUES 2");

        MaterializedResult showStats = computeActual("SHOW STATS FOR (SELECT \"$row_id\", \"$last_updated_sequence_number\" FROM " + tableName + ")");
        assertThat(showStats.project("column_name").getOnlyColumnAsSet())
                .contains("$row_id", "$last_updated_sequence_number");

        assertQueryFails(
                "ALTER TABLE " + tableName + " DROP COLUMN \"$row_id\"",
                "line 1:1: Cannot drop hidden column");
        assertQueryFails(
                "ALTER TABLE " + tableName + " DROP COLUMN \"$last_updated_sequence_number\"",
                "line 1:1: Cannot drop hidden column");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testMaterializedViewRetainsRowLineageColumns()
    {
        ALL_FILE_FORMATS.forEach(this::assertMaterializedViewRetainsRowLineageColumns);
    }

    private void assertMaterializedViewRetainsRowLineageColumns(String fileFormat)
    {
        String tableName = "test_v3_mv_lineage_" + randomNameSuffix();
        String materializedViewName = "mv_v3_lineage_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, v VARCHAR) WITH (format = '" + fileFormat + "', format_version = 3)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a'), (2, 'b'), (3, 'c')", 3);

        assertUpdate(
                """
                CREATE MATERIALIZED VIEW %s AS
                SELECT id, "$row_id" AS row_id, "$last_updated_sequence_number" AS last_updated_sequence_number
                FROM %s
                """.formatted(materializedViewName, tableName));
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 3);

        assertThat(computeActual("SELECT id, row_id, last_updated_sequence_number FROM " + materializedViewName + " ORDER BY id"))
                .isEqualTo(computeActual("SELECT id, \"$row_id\", \"$last_updated_sequence_number\" FROM " + tableName + " ORDER BY id"));

        assertUpdate("UPDATE " + tableName + " SET v = 'bb' WHERE id = 2", 1);
        assertUpdate("REFRESH MATERIALIZED VIEW " + materializedViewName, 3);

        assertThat(computeActual("SELECT id, row_id, last_updated_sequence_number FROM " + materializedViewName + " ORDER BY id"))
                .isEqualTo(computeActual("SELECT id, \"$row_id\", \"$last_updated_sequence_number\" FROM " + tableName + " ORDER BY id"));

        assertUpdate("DROP MATERIALIZED VIEW " + materializedViewName);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testRowLineageUpgradeBehavior()
    {
        ALL_FILE_FORMATS.forEach(this::assertRowLineageUpgradeBehavior);
    }

    @Test
    void testImmediateUpdateAfterV2ToV3UpgradeAssignsRowId()
    {
        ALL_FILE_FORMATS.forEach(this::assertImmediateUpdateAfterV2ToV3UpgradeAssignsRowId);
    }

    private void assertImmediateUpdateAfterV2ToV3UpgradeAssignsRowId(String fileFormat)
    {
        String tableName = "test_upgrade_v2_to_v3_update_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, v VARCHAR) WITH (format = '" + fileFormat + "', format_version = 2)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a'), (2, 'b'), (3, 'c')", 3);

        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format_version = 3");

        assertThat(computeScalar("SELECT \"$row_id\" FROM " + tableName + " WHERE id = 2")).isNull();
        long beforeUpdateSequenceNumber = (Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + tableName + " WHERE id = 2");

        assertUpdate("UPDATE " + tableName + " SET v = 'bb' WHERE id = 2", 1);

        assertThat(query("SELECT v FROM " + tableName + " WHERE id = 2"))
                .matches("VALUES (VARCHAR 'bb')");
        assertThat((Long) computeScalar("SELECT \"$row_id\" FROM " + tableName + " WHERE id = 2")).isNotNull();
        assertThat((Long) computeScalar("SELECT \"$last_updated_sequence_number\" FROM " + tableName + " WHERE id = 2"))
                .isGreaterThan(beforeUpdateSequenceNumber);

        assertUpdate("DROP TABLE " + tableName);
    }

    private void assertRowLineageUpgradeBehavior(String fileFormat)
    {
        String tableName = "test_v2_to_v3_row_lineage_" + randomNameSuffix();

        // Create a v2 table and write an initial snapshot. v2 snapshots do not have row IDs assigned.
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, v VARCHAR) WITH (format = '" + fileFormat + "', format_version = 2)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a'), (2, 'b'), (3, 'c')", 3);

        BaseTable table = loadTable(tableName);
        table.refresh();
        long v2SnapshotId = table.currentSnapshot().snapshotId();

        // v2 tables should not expose row-lineage columns.
        assertQueryFails(
                "SELECT \"$row_id\" FROM " + tableName,
                ".*Column '\\$row_id' cannot be resolved.*");
        assertQueryFails(
                "SELECT \"$last_updated_sequence_number\" FROM " + tableName,
                ".*Column '\\$last_updated_sequence_number' cannot be resolved.*");

        // Upgrade the table metadata to v3. This does not rewrite old snapshots,
        // so existing rows still have NULL $row_id in old snapshots.
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES format_version = 3");

        table.refresh();
        long postUpgradeSnapshotId = table.currentSnapshot().snapshotId();

        // Immediately after upgrade (no new snapshot yet):
        // - still reading the pre-upgrade data files, so $row_id remains NULL for all rows
        // - Trino still synthesizes $last_updated_sequence_number, so it remains non-null
        assertThat(query(
                """
                SELECT
                  count(*) AS row_count,
                  count_if("$row_id" IS NULL) AS row_id_nulls,
                  count_if("$last_updated_sequence_number" IS NULL) AS lusn_nulls,
                  count(DISTINCT "$row_id") AS distinct_row_id,
                  count(DISTINCT "$last_updated_sequence_number") AS distinct_lusn_values_in_snapshot
                FROM %s FOR VERSION AS OF %s
                """.formatted(tableName, postUpgradeSnapshotId)))
                .matches("VALUES (BIGINT '3', BIGINT '3', BIGINT '0', BIGINT '0', BIGINT '1')");

        // Old snapshots are still queryable with row-lineage columns once the table format is v3.
        assertThat(query(
                """
                SELECT
                  count(*) AS row_count,
                  count_if("$row_id" IS NULL) AS row_id_nulls,
                  count_if("$last_updated_sequence_number" IS NULL) AS lusn_nulls,
                  count(DISTINCT "$row_id") AS distinct_row_id,
                  count(DISTINCT "$last_updated_sequence_number") AS distinct_lusn_values_in_snapshot
                FROM %s FOR VERSION AS OF %s
                """.formatted(tableName, v2SnapshotId)))
                .matches("VALUES (BIGINT '3', BIGINT '3', BIGINT '0', BIGINT '0', BIGINT '1')");

        // Create the first post-upgrade snapshot. This is when Iceberg assigns first-row-id ranges to manifests/files,
        // and $row_id becomes materializable for all rows visible in the new snapshot.
        assertUpdate("INSERT INTO " + tableName + " VALUES (4, 'd')", 1);

        table.refresh();
        long firstAssignedSnapshotId = table.currentSnapshot().snapshotId();

        // After the first v3 snapshot:
        // - all rows should have non-null $row_id and non-null $last_updated_sequence_number
        // - $row_id should be unique across the 4 rows
        // - distinct_lusn_values_in_snapshot is 2 because the snapshot contains rows written in two different commits
        //   (the original v2 insert commit and this post-upgrade insert commit)
        assertThat(query(
                """
                SELECT
                  count(*) AS row_count,
                  count_if("$row_id" IS NULL) AS row_id_nulls,
                  count_if("$last_updated_sequence_number" IS NULL) AS lusn_nulls,
                  count(DISTINCT "$row_id") AS distinct_row_id,
                  count(DISTINCT "$last_updated_sequence_number") AS distinct_lusn_values_in_snapshot
                FROM %s FOR VERSION AS OF %s
                """.formatted(tableName, firstAssignedSnapshotId)))
                .matches("VALUES (BIGINT '4', BIGINT '0', BIGINT '0', BIGINT '4', BIGINT '2')");

        // Baseline snapshot for "before update" comparisons.
        long beforeUpdateSnapshotId = firstAssignedSnapshotId;

        // Update one row, producing a new snapshot.
        assertUpdate("UPDATE " + tableName + " SET v = 'bb' WHERE id = 2", 1);

        // Value updated.
        assertThat(query("SELECT v FROM " + tableName + " WHERE id = 2"))
                .matches("VALUES (VARCHAR 'bb')");

        // UPDATE preserves $row_id (source row id is copied to the new row).
        assertThat(query(
                """
                SELECT
                  (SELECT "$row_id" FROM %s WHERE id = 2) =
                  (SELECT "$row_id" FROM %s FOR VERSION AS OF %s WHERE id = 2)
                """.formatted(tableName, tableName, beforeUpdateSnapshotId)))
                .matches("VALUES (BOOLEAN 'true')");

        // The updated row should have a higher last-updated sequence number than it did in the baseline snapshot.
        assertThat(query(
                """
                SELECT
                  (SELECT "$last_updated_sequence_number" FROM %s WHERE id = 2) >
                  (SELECT "$last_updated_sequence_number" FROM %s FOR VERSION AS OF %s WHERE id = 2)
                """.formatted(tableName, tableName, beforeUpdateSnapshotId)))
                .matches("VALUES (BOOLEAN 'true')");

        // After the update:
        // - still no NULLs for $row_id or $last_updated_sequence_number
        // - $row_id remains unique
        // - distinct_lusn_values_in_snapshot is 3 because the table now contains rows written across three commits:
        //   initial v2 insert, first post-upgrade insert, and this update commit.
        assertThat(query(
                """
                SELECT
                  count(*) AS row_count,
                  count_if("$row_id" IS NULL) AS row_id_nulls,
                  count_if("$last_updated_sequence_number" IS NULL) AS lusn_nulls,
                  count(DISTINCT "$row_id") AS distinct_row_id,
                  count(DISTINCT "$last_updated_sequence_number") AS distinct_lusn_values_in_snapshot
                FROM %s
                """.formatted(tableName)))
                .matches("VALUES (BIGINT '4', BIGINT '0', BIGINT '0', BIGINT '4', BIGINT '3')");

        assertUpdate("DROP TABLE " + tableName);
    }

    private BaseTable loadTable(String tableName)
    {
        return IcebergTestUtils.loadTable(tableName, metastore, fileSystemFactory, "hive", "tpch");
    }

    @Test
    void testV3AllowsEncryptionKeyPropertyForReads()
    {
        String tableName = "test_v3_encryption_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER) WITH (format = 'ORC', format_version = 3)");
        assertUpdate("INSERT INTO " + tableName + " VALUES 1", 1);

        // Set encryption.key-id property via Iceberg API
        BaseTable icebergTable = loadTable(tableName);
        icebergTable.updateProperties()
                .set("encryption.key-id", "test_key")
                .commit();

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testIcebergWritesAndTrinoReadsDeletionVector()
            throws Exception
    {
        String tableName = "deletion_vector" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER) WITH (format_version = 3)");

        Table icebergTable = loadTable(tableName);

        // Write a data file with 5 rows: ids 0 to 4
        String dataPath = Path.of(icebergTable.location()).resolve("data")
                .resolve("data-" + UUID.randomUUID() + ".parquet")
                .toString();
        try (DataWriter<Record> writer = Parquet.writeData(icebergTable.io().newOutputFile(dataPath))
                .forTable(icebergTable)
                .withSpec(icebergTable.spec())
                .withPartition(null) // unpartitioned
                .createWriterFunc(GenericParquetWriter::create)
                .build()) {
            Record record = GenericRecord.create(icebergTable.schema());
            for (int i = 0; i < 5; i++) {
                record.setField("id", i);
                writer.write(record);
            }
            writer.close();

            icebergTable.newFastAppend()
                    .appendFile(writer.toDataFile())
                    .commit();
        }

        // Write a deletion vector for rows 0 and 3
        try (DVFileWriter dvWriter = new BaseDVFileWriter(
                OutputFileFactory.builderFor(icebergTable, 1, 1).format(FileFormat.PUFFIN).build(),
                _ -> PositionDeleteIndex.empty())) {
            dvWriter.delete(dataPath, 0L, icebergTable.spec(), null);
            dvWriter.delete(dataPath, 3L, icebergTable.spec(), null);
            dvWriter.close();

            icebergTable.newRowDelta()
                    .addDeletes(getOnlyElement(dvWriter.result().deleteFiles()))
                    .commit();
        }

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1), (2), (4)");

        // Also verify Iceberg-written Puffin deletion vectors against ORC and AVRO data files
        Session singleWriterSession = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                .build();
        for (String format : List.of("ORC", "AVRO")) {
            String formatTable = "deletion_vector_" + format.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
            assertUpdate("CREATE TABLE " + formatTable + " (id INTEGER) WITH (format = '" + format + "', format_version = 3)");
            try {
                assertUpdate(singleWriterSession, "INSERT INTO " + formatTable + " VALUES 0, 1, 2, 3, 4", 5);
                String formatDataPath = (String) computeScalar("SELECT file_path FROM \"" + formatTable + "$files\"");
                Table formatIcebergTable = loadTable(formatTable);
                try (DVFileWriter dvWriter = new BaseDVFileWriter(
                        OutputFileFactory.builderFor(formatIcebergTable, 1, 1).format(FileFormat.PUFFIN).build(),
                        _ -> PositionDeleteIndex.empty())) {
                    dvWriter.delete(formatDataPath, 0L, formatIcebergTable.spec(), null);
                    dvWriter.delete(formatDataPath, 3L, formatIcebergTable.spec(), null);
                    dvWriter.close();

                    formatIcebergTable.newRowDelta()
                            .addDeletes(getOnlyElement(dvWriter.result().deleteFiles()))
                            .commit();
                }
                assertThat(query("SELECT * FROM " + formatTable)).matches("VALUES (1), (2), (4)");
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS " + formatTable);
            }
        }

        // Verify new columns for data files: delete-specific columns are NULL
        assertThat(query(
                "SELECT referenced_data_file, content_offset, content_size_in_bytes, " +
                        "file_sequence_number IS NOT NULL, data_sequence_number IS NOT NULL, " +
                        "manifest_location IS NOT NULL, pos IS NOT NULL " +
                        "FROM \"" + tableName + "$files\" WHERE content = 0"))
                .matches("VALUES (CAST(NULL AS VARCHAR), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), true, true, true, true)");

        // Verify new columns for deletion vector: referenced_data_file matches the data file, content_offset and content_size_in_bytes are set
        assertThat(query(
                "SELECT referenced_data_file IS NOT NULL, content_offset IS NOT NULL, " +
                        "content_size_in_bytes IS NOT NULL AND content_size_in_bytes > 0, " +
                        "file_sequence_number IS NOT NULL, data_sequence_number IS NOT NULL, " +
                        "manifest_location IS NOT NULL, pos IS NOT NULL " +
                        "FROM \"" + tableName + "$files\" WHERE content = 1"))
                .matches("VALUES (true, true, true, true, true, true, true)");

        // Verify referenced_data_file for the DV matches the data file path
        assertThat(query(
                "SELECT dv.referenced_data_file = df.file_path " +
                        "FROM \"" + tableName + "$files\" dv " +
                        "JOIN \"" + tableName + "$files\" df ON dv.content = 1 AND df.content = 0"))
                .matches("VALUES (true)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testTrinoWritesAndReadsDeletionVector()
    {
        try (TestTable table = newTrinoTable("trino_v3_dv_delete", "(id INTEGER) WITH (format = 'PARQUET', format_version = 3)")) {
            // 1000 rows: 1..1000
            for (int i = 0; i < 10; i++) {
                assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(%s, %s)) t(x)".formatted(i * 100 + 1, (i + 1) * 100), 100);
            }

            // verify insert
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 2 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '1000', INTEGER '1', INTEGER '1000', BIGINT '500', BIGINT '200', BIGINT '10')");

            // delete nothing
            assertUpdate("DELETE FROM " + table.getName() + " WHERE random() > 1", 0);

            // verify nothing deleted and no deletion vectors created
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 2 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '1000', INTEGER '1', INTEGER '1000', BIGINT '500', BIGINT '200', BIGINT '10')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");

            // delete evens => 500 rows removed
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 2 = 0", 500);

            // verify delete
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 2 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '500', INTEGER '1', INTEGER '999', BIGINT '0', BIGINT '100', BIGINT '10')");

            // Check DV via $files: cardinality 500, 10 PUFFIN entries, 1 file
            assertThat(query("SELECT sum(record_count), count(*), count_if(file_format = 'PUFFIN'), count(distinct file_path) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '500', BIGINT '10', BIGINT '10', BIGINT '1')");

            // Verify new columns for DVs: delete-specific columns are set, sequence numbers and manifest_location present
            assertThat(query(
                    "SELECT bool_and(referenced_data_file IS NOT NULL), " +
                            "bool_and(content_offset IS NOT NULL), " +
                            "bool_and(content_size_in_bytes IS NOT NULL AND content_size_in_bytes > 0), " +
                            "bool_and(file_sequence_number IS NOT NULL), " +
                            "bool_and(manifest_location IS NOT NULL) " +
                            "FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (true, true, true, true, true)");

            // Verify data files have NULL for delete-specific columns
            assertThat(query(
                    "SELECT bool_and(referenced_data_file IS NULL), " +
                            "bool_and(content_offset IS NULL), " +
                            "bool_and(content_size_in_bytes IS NULL) " +
                            "FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (true, true, true)");

            // Verify referenced_data_file for each DV matches an actual data file path
            assertThat(query(
                    "SELECT count(*) FROM \"" + table.getName() + "$files\" dv " +
                            "WHERE dv.content = 1 AND dv.referenced_data_file IN " +
                            "(SELECT file_path FROM \"" + table.getName() + "$files\" WHERE content = 0)"))
                    .matches("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1");

            // delete multiples of 5 => 100 rows removed
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 5 = 0", 100);

            // verify delete
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 2 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '400', INTEGER '1', INTEGER '999', BIGINT '0', BIGINT '0', BIGINT '10')");

            // Check DV via $files: cardinality 600, 10 PUFFIN entries, 1 file
            assertThat(query("SELECT sum(record_count), count(*), count_if(file_format = 'PUFFIN'), count(distinct file_path) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '600', BIGINT '10', BIGINT '10', BIGINT '1')");
        }
    }

    @Test
    void testTrinoWritesAndReadsDeletionVectorPartitioned()
    {
        try (TestTable table = newTrinoTable("trino_v3_dv_delete_part", "(id INTEGER) WITH (format = 'PARQUET', format_version = 3, partitioning = ARRAY['bucket(id, 7)'])")) {
            for (int i = 0; i < 10; i++) {
                assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(%s, %s)) t(x)".formatted(i * 100 + 1, (i + 1) * 100), 100);
            }

            // verify insert
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 2 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '1000', INTEGER '1', INTEGER '1000', BIGINT '500', BIGINT '200', BIGINT '70')");

            // delete evens => 500 rows removed
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 2 = 0", 500);

            // verify delete
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 2 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '500', INTEGER '1', INTEGER '999', BIGINT '0', BIGINT '100', BIGINT '70')");

            // Check DV via $files: cardinality 500, PUFFIN delete entry for each data file
            assertThat(query("SELECT sum(record_count), count(*), count_if(file_format = 'PUFFIN'), count(distinct file_path) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '500', BIGINT '70', BIGINT '70', BIGINT '1')");

            // delete multiples of 5 => 100 rows removed
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 5 = 0", 100);

            // verify delete
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 2 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '400', INTEGER '1', INTEGER '999', BIGINT '0', BIGINT '0', BIGINT '70')");

            // Check DV via $files again: cardinality 600, PUFFIN delete entry for each data file, 2 total puffin files (not all partitions are modified)
            assertThat(query("SELECT sum(record_count), count(*), count_if(file_format = 'PUFFIN'), count(distinct file_path) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '600', BIGINT '70', BIGINT '70', BIGINT '2')");

            // delete odds => 400 rows removed; every data file is now fully deleted
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 2 = 1", 400);

            // verify delete
            assertThat(query("SELECT count(*) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '0')");

            // Fully-deleted data files are dropped (metadata delete) instead of getting a DV, so no data or delete files remain
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '0')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");

            // re-insert 100 rows
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(1, 100)) t(x)", 100);
            assertThat(query("SELECT count(*), min(id), max(id) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '100', INTEGER '1', INTEGER '100')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testFullyDeletedDataFileIsDroppedInsteadOfWritingDeletionVector(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable("test_full_delete_v3", "(id INTEGER) WITH (format = '%s', format_version = 3)".formatted(format))) {
            // First file: rows 1..100. Second file: rows 101..200.
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(1, 100)) t(x)", 100);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(101, 200)) t(x)", 100);
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '2')");

            // Delete every row of the first file only, in a single statement; the second file is untouched.
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id <= 100", 100);
            assertThat(query("SELECT count(*), min(id), max(id) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '100', INTEGER '101', INTEGER '200')");

            // The fully-deleted data file is dropped: only one data file remains and no DV was written for it.
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '1')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileAcrossTwoCommitsIsDropped()
    {
        try (TestTable table = newTrinoTable("test_full_delete_merge_v3", "(id INTEGER) WITH (format = 'PARQUET', format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(1, 100)) t(x)", 100);

            // Partial delete: creates a DV, data file remains.
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id <= 50", 50);
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '1')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '1')");

            // Delete the remaining rows in a separate commit; merged deletes (old DV + new) now cover the whole file.
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id > 50", 50);
            assertThat(query("SELECT count(*) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '0')");

            // The data file and its old DV are both gone; nothing references the dropped file any more.
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '0')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileViaUpdateIsDropped()
    {
        try (TestTable table = newTrinoTable("test_full_update_delete_v3", "(id INTEGER, v VARCHAR) WITH (format = 'PARQUET', format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x, 'a' FROM UNNEST(sequence(1, 100)) t(x)", 100);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x, 'a' FROM UNNEST(sequence(101, 200)) t(x)", 100);

            // UPDATE that matches every row of the first file only (UPDATE = delete + insert under the hood).
            assertUpdate("UPDATE " + table.getName() + " SET v = 'b' WHERE id <= 100", 100);
            assertThat(query("SELECT count(*), count_if(v = 'b'), count_if(v = 'a') FROM " + table.getName()))
                    .matches("VALUES (BIGINT '200', BIGINT '100', BIGINT '100')");

            // The original first file (now fully superseded) is dropped rather than paired with a full-coverage DV.
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileViaMergeIsDropped()
    {
        try (TestTable table = newTrinoTable("test_full_merge_delete_v3", "(id INTEGER) WITH (format = 'PARQUET', format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(1, 100)) t(x)", 100);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x FROM UNNEST(sequence(101, 200)) t(x)", 100);

            // MERGE that deletes every row of the first file only.
            assertUpdate(
                    "MERGE INTO " + table.getName() + " t USING (SELECT * FROM UNNEST(sequence(1, 100)) s(id)) s ON (t.id = s.id) " +
                            "WHEN MATCHED THEN DELETE",
                    100);
            assertThat(query("SELECT count(*), min(id), max(id) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '100', INTEGER '101', INTEGER '200')");

            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '1')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileUnderPreviousPartitionSpecIsDropped()
    {
        try (TestTable table = newTrinoTable("test_full_delete_previous_spec_v3", "(id INTEGER, part INTEGER) WITH (format = 'PARQUET', format_version = 3, partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x, x % 2 FROM UNNEST(sequence(1, 100)) t(x)", 100);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['bucket(id, 4)']");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x, x % 2 FROM UNNEST(sequence(101, 200)) t(x)", 100);
            long dataFiles = (long) computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0");
            long droppedDataFiles = (long) computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0 AND partition.part = 0");

            // Delete every row of the previous spec's files for part = 0
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id <= 100 AND part = 0", 50);
            assertThat(query("SELECT count(*), count_if(id <= 100) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '150', BIGINT '50')");

            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '%s')".formatted(dataFiles - droppedDataFiles));
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileWithTemporalPartitionIsDropped()
    {
        try (TestTable table = newTrinoTable("test_full_delete_day_partition_v3", "(id INTEGER, ts TIMESTAMP(6)) WITH (format = 'PARQUET', format_version = 3, partitioning = ARRAY['day(ts)'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, TIMESTAMP '2026-01-01 01:00:00'), (2, TIMESTAMP '2026-01-01 02:00:00')", 2);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, TIMESTAMP '2026-01-02 01:00:00'), (4, TIMESTAMP '2026-01-02 02:00:00')", 2);

            assertUpdate("DELETE FROM " + table.getName() + " WHERE id <= 2", 2);
            assertThat(query("SELECT id FROM " + table.getName()))
                    .matches("VALUES 3, 4");

            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '1')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileWithBucketPartitionIsDropped()
    {
        try (TestTable table = newTrinoTable("test_full_delete_bucket_partition_v3", "(id INTEGER, grp INTEGER) WITH (format = 'PARQUET', format_version = 3, partitioning = ARRAY['bucket(id, 4)'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x, 1 FROM UNNEST(sequence(1, 100)) t(x)", 100);
            long removedDataFiles = (long) computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x, 2 FROM UNNEST(sequence(101, 200)) t(x)", 100);
            long dataFiles = (long) computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0");

            // Every file of the first insert is fully deleted, in each bucket
            assertUpdate("DELETE FROM " + table.getName() + " WHERE grp = 1", 100);
            assertThat(query("SELECT count(*), min(id) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '100', INTEGER '101')");

            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '%s')".formatted(dataFiles - removedDataFiles));
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileWithNullPartitionIsDropped()
    {
        try (TestTable table = newTrinoTable("test_full_delete_null_partition_v3", "(id INTEGER, part INTEGER) WITH (format = 'PARQUET', format_version = 3, partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, NULL), (2, NULL), (3, 1), (4, 1)", 4);

            assertUpdate("DELETE FROM " + table.getName() + " WHERE id <= 2", 2);
            assertThat(query("SELECT id FROM " + table.getName()))
                    .matches("VALUES 3, 4");

            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 0"))
                    .matches("VALUES (BIGINT '1')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (BIGINT '0')");
        }
    }

    @Test
    void testFullyDeletedDataFileWithMultipleSplitsIsDropped()
    {
        String tableName = "test_full_delete_multiple_splits_v3_" + randomNameSuffix();
        assertUpdate(
                Session.builder(getSession()).setCatalogSessionProperty("iceberg", "parquet_writer_row_group_max_row_count", "1000").build(),
                "CREATE TABLE " + tableName + " WITH (format = 'PARQUET', format_version = 3) AS SELECT x AS id FROM UNNEST(sequence(1, 5000)) t(x)",
                5000);
        // Each row group gets its own split, and the coordinator merges the deletion vectors of all splits
        // before checking the record count
        loadTable(tableName).updateProperties().set(SPLIT_SIZE, "100").commit();
        assertThat(loadTable(tableName).newScan().planTasks()).hasSizeGreaterThan(1);

        assertUpdate("DELETE FROM " + tableName + " WHERE id > 0", 5000);
        assertThat(query("SELECT * FROM " + tableName)).returnsEmptyResult();

        assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 0"))
                .matches("VALUES (BIGINT '0')");
        assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 1"))
                .matches("VALUES (BIGINT '0')");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testV2ToV3MigrationWithDeletes()
    {
        try (TestTable table = newTrinoTable("trino_v2_to_v3_dv_migration", "(id INTEGER, grp INTEGER) WITH (format = 'PARQUET', format_version = 2)")) {
            // 1000 rows: id=1..1000, grp cycles 0..6 (just to have a second column)
            for (int i = 0; i < 10; i++) {
                assertUpdate("INSERT INTO " + table.getName() + " SELECT x, x %% 7 FROM UNNEST(sequence(%s, %s)) t(x)".formatted(i * 100 + 1, (i + 1) * 100), 100);
            }

            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 3 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '1000', INTEGER '1', INTEGER '1000', BIGINT '333', BIGINT '200', BIGINT '10')");

            // v2 delete files (legacy position deletes)
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 3 = 0", 333);

            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 3 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '667', INTEGER '1', INTEGER '1000', BIGINT '0', BIGINT '134', BIGINT '10')");

            // Ensure we produced legacy delete files and no Puffin yet
            assertThat(query("SELECT count_if(file_format <> 'PUFFIN') > 0, count_if(file_format = 'PUFFIN') > 0 FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (true, false)");

            // Upgrade table to v3
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 3");

            // Verify data still correct after upgrade
            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 3 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '667', INTEGER '1', INTEGER '1000', BIGINT '0', BIGINT '134', BIGINT '10')");

            // Additional deletes in v3 should be recorded as deletion vectors and still respect the v2 deletes
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 5 = 0", 134);

            assertThat(query("SELECT count(*), min(id), max(id), count_if(id % 3 = 0), count_if(id % 5 = 0), count(distinct \"$path\") FROM " + table.getName()))
                    .matches("VALUES (BIGINT '533', INTEGER '1', INTEGER '998', BIGINT '0', BIGINT '0', BIGINT '10')");

            // Ensure v3 deletion vectors (Puffin) are present after the upgrade
            assertThat(query("SELECT count_if(file_format <> 'PUFFIN') > 0, count_if(file_format = 'PUFFIN') > 0 FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (true, true)");

            // delete remaining rows; every data file is now fully deleted and dropped, so no new DV is written
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 3 > 0", 533);
            assertThat(query("SELECT count(*) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '0')");

            // The legacy partition-scoped delete file lingers (it is never removed on its own), but no Puffin file
            // remains since all data files were dropped instead of getting a full-coverage deletion vector
            assertThat(query("SELECT count_if(file_format <> 'PUFFIN') > 0, count_if(file_format = 'PUFFIN') > 0 FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES (true, false)");
        }
    }

    @Test
    void testV2ToV3MigrationWithFileScopedPositionDeletes()
            throws Exception
    {
        try (TestTable table = newTrinoTable("trino_v2_to_v3_file_scoped_deletes", "(id INTEGER) WITH (format = 'PARQUET', format_version = 2)")) {
            Session singleWriterSession = Session.builder(getSession())
                    .setSystemProperty("task_min_writer_count", "1")
                    .build();
            assertUpdate(singleWriterSession, "INSERT INTO " + table.getName() + " VALUES 1, 2, 3, 4, 5", 5);
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$files\""))
                    .matches("VALUES BIGINT '1'");
            String dataFilePath = (String) computeScalar("SELECT file_path FROM \"" + table.getName() + "$files\"");

            // Other engines may scope a v2 position delete file to the one data file it applies to
            Table icebergTable = loadTable(table.getName());
            String deletePath = Path.of(icebergTable.location()).resolve("data")
                    .resolve("delete-" + UUID.randomUUID() + ".parquet")
                    .toString();
            EncryptedOutputFile outputFile = encryptedOutput(icebergTable.io().newOutputFile(deletePath), EncryptionKeyMetadata.EMPTY);
            PositionDeleteWriter<Object> writer = FormatModelRegistry.positionDeleteWriteBuilder(FileFormat.PARQUET, outputFile)
                    .spec(icebergTable.spec())
                    .build();
            try (Closeable _ = writer) {
                writer.write(PositionDelete.create().set(dataFilePath, 0L));
            }
            DeleteFile deleteFile = FileMetadata.deleteFileBuilder(icebergTable.spec())
                    .copy(writer.toDeleteFile())
                    .withReferencedDataFile(dataFilePath)
                    .build();
            icebergTable.newRowDelta().addDeletes(deleteFile).commit();

            assertThat(query("SELECT id FROM " + table.getName()))
                    .matches("VALUES 2, 3, 4, 5");

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 3");

            // The new deletion vector absorbs the v2 position delete, which is removed from the table
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 3", 1);
            assertThat(query("SELECT id FROM " + table.getName()))
                    .matches("VALUES 2, 4, 5");
            assertThat(query("SELECT file_format FROM \"" + table.getName() + "$files\" WHERE content = 1"))
                    .matches("VALUES VARCHAR 'PUFFIN'");
        }
    }

    @Test
    void testV3DeletionVectorWithExistingEqualityDeletes()
            throws Exception
    {
        try (TestTable table = newTrinoTable("test_v3_dv_with_equality", "(id INTEGER, grp INTEGER) WITH (format = 'PARQUET', format_version = 2)")) {
            // Insert data: 100 rows with id=1..100, grp=id%5
            assertUpdate("INSERT INTO " + table.getName() + " SELECT x, x % 5 FROM UNNEST(sequence(1, 100)) t(x)", 100);

            assertThat(query("SELECT count(*), count_if(grp = 0), count_if(grp = 1) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '100', BIGINT '20', BIGINT '20')");

            // Add equality delete for grp = 1
            Table icebergTable = loadTable(table.getName());
            writeEqualityDeleteForTable(icebergTable, fileSystemFactory, Optional.empty(), Optional.empty(), ImmutableMap.of("grp", 1), Optional.empty());

            // Verify equality delete applied
            assertThat(query("SELECT count(*), count_if(grp = 0), count_if(grp = 1) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '80', BIGINT '20', BIGINT '0')");

            // Upgrade to v3
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES format_version = 3");

            // Verify data still correct after upgrade (equality deletes still work)
            assertThat(query("SELECT count(*), count_if(grp = 0), count_if(grp = 1) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '80', BIGINT '20', BIGINT '0')");

            // Delete some rows using deletion vectors (id % 10 = 0 -> 10 rows, none overlap with grp=1)
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id % 10 = 0", 10);

            // Verify both equality deletes and deletion vectors work together
            // 80 - 10 = 70 rows remain; grp=0 had 20 rows, 10 deleted (10,20,30,40,50,60,70,80,90,100 all have grp=0)
            assertThat(query("SELECT count(*), count_if(grp = 0), count_if(grp = 1), count_if(id % 10 = 0) FROM " + table.getName()))
                    .matches("VALUES (BIGINT '70', BIGINT '10', BIGINT '0', BIGINT '0')");
        }
    }

    @Test
    void testOrcTimestampNanoFiltering()
    {
        String tableName = "test_orc_timestamp_nano_filtering_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE " + tableName + " (d TIMESTAMP(9), b INTEGER) WITH (format = 'ORC')");

            // Insert data with nanosecond precision
            assertUpdate("INSERT INTO " + tableName + " VALUES " +
                    "(TIMESTAMP '2024-01-15 10:00:00.000000001', 1)," +
                    "(TIMESTAMP '2024-01-15 10:59:59.999999999', 2)," +
                    "(TIMESTAMP '2024-01-15 11:00:00.000000001', 3)," +
                    "(TIMESTAMP '2024-01-15 11:30:45.123456789', 4)", 4);

            assertThat(query("SELECT d, b FROM " + tableName + " ORDER BY b"))
                    .matches("VALUES " +
                            "(TIMESTAMP '2024-01-15 10:00:00.000000001', INTEGER '1'), " +
                            "(TIMESTAMP '2024-01-15 10:59:59.999999999', INTEGER '2'), " +
                            "(TIMESTAMP '2024-01-15 11:00:00.000000001', INTEGER '3'), " +
                            "(TIMESTAMP '2024-01-15 11:30:45.123456789', INTEGER '4')");

            // Test filter at hour boundary
            assertThat(query("SELECT b FROM " + tableName + " WHERE d >= TIMESTAMP '2024-01-15 11:00:00.000000000' ORDER BY b"))
                    .matches("VALUES INTEGER '3', INTEGER '4'");

            // Test filter with slightly later timestamp
            assertThat(query("SELECT b FROM " + tableName + " WHERE d >= TIMESTAMP '2024-01-15 11:00:00.000000001' ORDER BY b"))
                    .matches("VALUES INTEGER '3', INTEGER '4'");

            // Test filter that should return all rows
            assertThat(query("SELECT b FROM " + tableName + " WHERE d >= TIMESTAMP '2024-01-15 10:00:00.000000000' ORDER BY b"))
                    .matches("VALUES INTEGER '1', INTEGER '2', INTEGER '3', INTEGER '4'");

            // Test filter that should return first two rows
            assertThat(query("SELECT b FROM " + tableName + " WHERE d < TIMESTAMP '2024-01-15 11:00:00.000000000' ORDER BY b"))
                    .matches("VALUES INTEGER '1', INTEGER '2'");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    void testParquetDictionaryDisabledVariantColumn()
            throws IOException
    {
        try (TestTable table = newTrinoTable(
                "test_parquet_dict_disabled_variant_",
                "(dictionary variant, plain variant) WITH (format = 'PARQUET', format_version = 3)")) {
            loadTable(table.getName()).updateProperties()
                    .set(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "plain", "false")
                    .commit();

            assertUpdate(
                    """
                    INSERT INTO %s
                    SELECT v, v
                    FROM (
                        SELECT CAST(CAST(ROW(x %% 5, 'k') AS ROW(id integer, label varchar)) AS VARIANT) AS v
                        FROM UNNEST(sequence(1, 1000)) AS t(x)
                    )
                    """.formatted(table.getName()),
                    1000);

            List<String> columnsWithDictionary = getOnlyParquetDataFileMetadata(table.getName()).getBlocks().stream()
                    .flatMap(block -> block.columns().stream())
                    .filter(column -> column.getEncodingStats().hasDictionaryPages())
                    .map(column -> column.getPath().toDotString())
                    .collect(toImmutableList());
            assertThat(columnsWithDictionary).containsExactlyInAnyOrder("dictionary.metadata", "dictionary.value");

            assertThat(query("SELECT plain, count(*) FROM " + table.getName() + " GROUP BY plain"))
                    .matches(
                            """
                            VALUES
                                (CAST(CAST(ROW(0, 'k') AS ROW(id integer, label varchar)) AS VARIANT), BIGINT '200'),
                                (CAST(CAST(ROW(1, 'k') AS ROW(id integer, label varchar)) AS VARIANT), BIGINT '200'),
                                (CAST(CAST(ROW(2, 'k') AS ROW(id integer, label varchar)) AS VARIANT), BIGINT '200'),
                                (CAST(CAST(ROW(3, 'k') AS ROW(id integer, label varchar)) AS VARIANT), BIGINT '200'),
                                (CAST(CAST(ROW(4, 'k') AS ROW(id integer, label varchar)) AS VARIANT), BIGINT '200')
                            """);

            // The setting applies to all columns of a shredded variant
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES parquet_variant_shredding_mode = 'AUTO'");
            assertUpdate("INSERT INTO " + table.getName() + " SELECT * FROM " + table.getName(), 1000);
            columnsWithDictionary = getOnlyParquetDataFileMetadata(table.getName()).getBlocks().stream()
                    .flatMap(block -> block.columns().stream())
                    .filter(column -> column.getEncodingStats().hasDictionaryPages())
                    .map(column -> column.getPath().toDotString())
                    .collect(toImmutableList());
            assertThat(columnsWithDictionary)
                    .contains("dictionary.metadata", "dictionary.typed_value.id.typed_value")
                    .allMatch(column -> column.startsWith("dictionary."));
        }
    }

    @Test
    void testReadShreddedVariantWrittenByIceberg()
            throws IOException
    {
        String tableName = "test_shredded_variant_" + randomNameSuffix();
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "v", Types.VariantType.get()));
        Table table = createV3Table(tableName, schema);

        MessageType shreddedType = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional group typed_value {
                    required group userId { optional binary value; optional int64 typed_value; }
                    required group city { optional binary value; optional binary typed_value (STRING); }
                    required group tags {
                      optional binary value;
                      optional group typed_value (LIST) {
                        repeated group list {
                          required group element { optional binary value; optional binary typed_value (STRING); }
                        }
                      }
                    }
                  }
                }
                """);
        VariantMetadata metadata = Variants.metadata("city", "extra", "tags", "userId");
        ValueArray tags = Variants.array();
        tags.add(Variants.of("a"));
        tags.add(Variants.of(7));
        ShreddedObject shredded = Variants.object(metadata);
        shredded.put("userId", Variants.of(100L));
        shredded.put("city", Variants.of("Lima"));
        shredded.put("tags", tags);
        ShreddedObject partiallyShredded = Variants.object(metadata);
        partiallyShredded.put("userId", Variants.of("unknown"));
        partiallyShredded.put("extra", Variants.of(true));

        String dataPath = table.location() + "/data/data-" + UUID.randomUUID() + ".parquet";
        try (DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(dataPath))
                .forTable(table)
                .withSpec(table.spec())
                .withPartition(null)
                .createWriterFunc(GenericParquetWriter::create)
                .variantShreddingFunc((_, _) -> shreddedType.getType("typed_value"))
                .build()) {
            Record record = GenericRecord.create(schema);
            writer.write(record.copy("id", 1, "v", Variant.of(metadata, shredded)));
            writer.write(record.copy("id", 2, "v", Variant.of(metadata, partiallyShredded)));
            writer.write(record.copy("id", 3, "v", Variant.of(metadata, Variants.of("text"))));
            writer.write(record.copy("id", 4, "v", Variant.of(metadata, Variants.ofNull())));
            writer.write(record.copy("id", 5));
            writer.close();
            DataFile dataFile = writer.toDataFile();
            // Iceberg writes bounds for the shredded fields of the column
            assertThat(dataFile.lowerBounds()).containsKey(2);
            assertThat(dataFile.upperBounds()).containsKey(2);
            table.newFastAppend().appendFile(dataFile).commit();
        }
        assertThat(getOnlyParquetDataFileMetadata(tableName).getFileMetaData().getSchema().containsPath(new String[] {"v", "typed_value", "userId", "typed_value"})).isTrue();

        assertThat(query("SELECT id, CAST(v AS JSON) FROM " + tableName))
                .matches(
                        """
                        VALUES
                            (1, JSON '{"city":"Lima","tags":["a",7],"userId":100}'),
                            (2, JSON '{"extra":true,"userId":"unknown"}'),
                            (3, JSON '"text"'),
                            (4, JSON 'null'),
                            (5, NULL)
                        """);
        assertThat(query("SELECT CAST(v['userId'] AS BIGINT), CAST(v['tags'][1] AS VARCHAR) FROM " + tableName + " WHERE id = 1"))
                .matches("VALUES (BIGINT '100', VARCHAR 'a')");
        assertThat(query("SELECT id FROM " + tableName + " WHERE v IS NULL"))
                .matches("VALUES 5");
        // Only the file written by Trino has the size of the column
        assertUpdate("INSERT INTO " + tableName + " VALUES (6, NULL), (7, CAST('text' AS VARIANT)), (8, CAST('text' AS VARIANT))", 3);
        assertThat(query("SHOW STATS FOR (SELECT v FROM " + tableName + ")"))
                .skippingTypesCheck()
                .matches("VALUES ('v', NULL, NULL, 0.25e0, NULL, NULL, NULL), (NULL, NULL, NULL, NULL, 8e0, NULL, NULL)");
        assertUpdate("DELETE FROM " + tableName + " WHERE v IS NULL OR id = 4", 3);
        assertThat(query("SELECT id FROM " + tableName))
                .matches("VALUES 1, 2, 3, 7, 8");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testWriteShreddedVariant()
            throws IOException
    {
        String values =
                """
                SELECT x, CAST(CAST(ROW(x, 'name' || CAST(x AS varchar), IF(x % 100 = 0, x)) AS ROW(id bigint, name varchar, rare bigint)) AS VARIANT) v, ARRAY[CAST(x AS VARIANT)] a
                FROM UNNEST(sequence(1, 10000)) AS t(x)
                """;
        String expected = "SELECT x, CAST(v AS JSON), CAST(a AS ARRAY(JSON)) FROM (" + values + ") UNION ALL VALUES (0, NULL, NULL), (-1, JSON '\"text\"', ARRAY[NULL])";
        String shreddedColumns = MessageTypeParser.parseMessageType(
                """
                message table {
                  optional int64 x = 1;
                  optional group v (VARIANT(1)) = 2 {
                    required binary metadata;
                    optional binary value;
                    optional group typed_value {
                      required group id { optional binary value; optional int64 typed_value (INTEGER(64,true)); }
                      required group name { optional binary value; optional binary typed_value (STRING); }
                    }
                  }
                  optional group a (LIST) = 3 {
                    repeated group list {
                      optional group element (VARIANT(1)) = 4 { required binary metadata; optional binary value; optional int64 typed_value (INTEGER(64,true)); }
                    }
                  }
                }
                """).getFields().toString();

        // A second writer can get too few rows to choose the columns
        Session singleWriterSession = Session.builder(getSession())
                .setSystemProperty("task_min_writer_count", "1")
                .build();
        try (TestTable source = newTrinoTable("test_write_shredded_variant_", "WITH (parquet_variant_shredding_mode = 'AUTO') AS " + values);
                TestTable unshredded = newTrinoTable("test_write_unshredded_variant_", "AS " + values)) {
            assertUpdate("INSERT INTO " + source.getName() + " VALUES (0, NULL, NULL), (-1, CAST('text' AS VARIANT), ARRAY[NULL])", 2);
            assertUpdate(singleWriterSession, "ALTER TABLE " + source.getName() + " EXECUTE optimize");
            assertThat(parquetColumns(source.getName())).containsExactly(shreddedColumns);

            // Unshredded variants stay unshredded when the schema is preserved
            String unshreddedColumns = IcebergParquetSchemaConverter.convert(loadTable(source.getName()).schema(), "table").getFields().toString();
            assertThat(parquetColumns(unshredded.getName())).containsExactly(unshreddedColumns);

            for (VariantShreddingMode mode : VariantShreddingMode.values()) {
                Session session = Session.builder(singleWriterSession)
                        .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_variant_shredding_mode", mode.name())
                        .build();
                String expectedColumns = mode == VariantShreddingMode.DISABLED ? unshreddedColumns : shreddedColumns;
                try (TestTable copy = new TestTable(sql -> getQueryRunner().execute(session, sql), "test_copy_shredded_variant_", "AS SELECT * FROM " + source.getName())) {
                    assertThat(parquetColumns(copy.getName())).containsExactly(expectedColumns);
                    assertUpdate(session, "INSERT INTO " + copy.getName() + " SELECT * FROM " + source.getName() + " WHERE x % 2 = 1", 5000);
                    // The first pages after a filter are small, and are merged without shredding
                    assertThat(parquetColumns(copy.getName())).containsExactly(expectedColumns);
                    assertUpdate(session, "ALTER TABLE " + copy.getName() + " EXECUTE optimize");
                    assertThat(parquetColumns(copy.getName())).containsExactly(expectedColumns);
                    assertThat(query("SELECT x, CAST(v AS JSON), CAST(a AS ARRAY(JSON)) FROM " + copy.getName()))
                            .matches(expected + " UNION ALL SELECT * FROM (" + expected + ") t(x, v, a) WHERE x % 2 = 1");

                    // The metrics of a variant do not depend on its columns, except for the size
                    assertVariantMetrics(copy.getName(), "v", 2, 15002, 1);
                    // The second null is the array that is null
                    assertVariantMetrics(copy.getName(), "a.list.element", 4, 15002, 2);
                    assertThat(query("SELECT count(*) FROM " + copy.getName() + " WHERE v IS NULL"))
                            .matches("VALUES BIGINT '1'");
                }
            }
        }
    }

    @Test
    void testReadOnlyUsedVariantFields()
    {
        String fields = IntStream.range(0, 30)
                .mapToObj("f%02d"::formatted)
                .collect(joining(", "));
        String fieldValues = IntStream.range(0, 30)
                .mapToObj("to_hex(sha256(to_utf8(x || '-%s')))"::formatted)
                .collect(joining(", "));
        try (TestTable table = newTrinoTable(
                "test_read_variant_fields_",
                "WITH (parquet_variant_shredding_mode = 'AUTO') AS SELECT x, CAST(ROW(x) AS ROW(a varchar)) r, IF(x NOT LIKE '%%5', CAST(CAST(ROW(%s) AS ROW(%s)) AS VARIANT)) v FROM (SELECT CAST(x AS varchar) x FROM UNNEST(sequence(1, 10000)) AS t(x))"
                        .formatted(fieldValues, fields.replaceAll("(f\\d+)", "$1 varchar")))) {
            Session wholeVariant = Session.builder(getSession())
                    .setCatalogSessionProperty(ICEBERG_CATALOG, "projection_pushdown_enabled", "false")
                    .build();
            for (String query : List.of(
                    "SELECT x, CAST(v['f01'] AS varchar) FROM %s",
                    "SELECT x, CAST(v['f01'] AS varchar) FROM %s WHERE CAST(v['f02'] AS varchar) < '8'",
                    "SELECT max(CAST(v['f01'] AS varchar)) FROM %s WHERE CAST(v['f02'] AS varchar) < '8'",
                    "SELECT CAST(v['f01'] AS varchar) FROM %s WHERE r.a > '5'",
                    "SELECT r.a, CAST(v['f01'] AS varchar) FROM %s",
                    "SELECT TRY(CAST(v['f01'] AS varchar)) FROM %s",
                    "SELECT TRY(CAST(v['f01'] AS varchar)) FROM %s WHERE TRY(CAST(v['f02'] AS varchar)) < '8'",
                    "SELECT v['f01'], transform(ARRAY[1, 2], e -> CASE WHEN e = 1 THEN CAST(v['f03'] AS varchar) END) FROM %s")) {
                String sql = query.formatted(table.getName());
                MaterializedResultWithPlan pruned = getDistributedQueryRunner().executeWithPlan(getSession(), sql);
                MaterializedResultWithPlan whole = getDistributedQueryRunner().executeWithPlan(wholeVariant, sql);
                assertEqualsIgnoreOrder(pruned.result(), whole.result(), sql);
                assertThat(getPhysicalInputBytes(pruned.queryId())).as(sql)
                        .isLessThan(getPhysicalInputBytes(whole.queryId()) / 5);
            }

            String plan = (String) computeScalar("EXPLAIN SELECT v['f01'] FROM " + table.getName());
            assertThat(plan).contains(":v:variant{['f01']}");
            // The statistics, which include the null fraction, are those of the whole column
            assertThat(getScanCpuEstimate(plan)).isEqualTo(getScanCpuEstimate((String) computeScalar("EXPLAIN SELECT v FROM " + table.getName())));

            // The other use of the column needs all fields
            for (String query : List.of(
                    "SELECT v['f01'], CAST(v AS JSON) FROM %s",
                    "SELECT v['f01'], transform(ARRAY['f03'], name -> CAST(v[name] AS varchar)) FROM %s",
                    "SELECT v['f01'] FROM %s WHERE json_format(CAST(v AS JSON)) LIKE '%%A\"}'")) {
                String sql = query.formatted(table.getName());
                assertEqualsIgnoreOrder(computeActual(sql), computeActual(wholeVariant, sql), sql);
            }
        }
    }

    private static String getScanCpuEstimate(String plan)
    {
        Matcher matcher = Pattern.compile("Scan.*?Estimates: \\{.*?cpu: ([^,]*)", Pattern.DOTALL).matcher(plan);
        assertThat(matcher.find()).as(plan).isTrue();
        return matcher.group(1);
    }

    @Test
    void testReadUsedVariantFieldsWithEqualityDelete()
            throws IOException
    {
        try (TestTable table = newTrinoTable("test_variant_fields_equality_delete_", "(v VARIANT)")) {
            // The table property would also shred the variant in the delete file
            Session session = Session.builder(getSession())
                    .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_variant_shredding_mode", "AUTO")
                    .build();
            assertUpdate(session, "INSERT INTO " + table.getName() + " SELECT CAST(CAST(ROW(x, -x) AS ROW(a bigint, b bigint)) AS VARIANT) FROM UNNEST(sequence(1, 1000)) AS t(x)", 1000);
            assertThat(parquetFiles(table.getName()))
                    .allMatch(metadata -> metadata.getFileMetaData().getSchema().getType("v").asGroupType().containsField("typed_value"));

            // The delete compares both fields, although the query uses only one of them
            VariantMetadata metadata = Variants.metadata("a", "b");
            ShreddedObject deleted = Variants.object(metadata);
            deleted.put("a", Variants.of(7L));
            deleted.put("b", Variants.of(-7L));
            writeEqualityDeleteForTable(loadTable(table.getName()), fileSystemFactory, Optional.empty(), Optional.empty(), ImmutableMap.of("v", Variant.of(metadata, deleted)), Optional.empty());

            assertThat(query("SELECT CAST(v['a'] AS bigint) FROM " + table.getName()))
                    .matches("SELECT x FROM UNNEST(sequence(1, 1000)) AS t(x) WHERE x <> 7");
        }
    }

    @Test
    void testSkipRowGroupsByVariantField()
    {
        try (TestTable table = newTrinoTable("test_skip_variant_row_groups_", "(v VARIANT) WITH (parquet_variant_shredding_mode = 'AUTO')")) {
            String insert = "INSERT INTO " + table.getName() + " SELECT CAST(MAP(ARRAY['a', 'o'], ARRAY[CAST(x AS VARIANT), CAST(MAP(ARRAY['b'], ARRAY[x]) AS VARIANT)]) AS VARIANT) FROM (SELECT %s FROM UNNEST(sequence(1, 1000)) AS t(x)) AS t(x)";
            // The first two files have a narrower type than the predicate
            assertUpdate(insert.formatted("CAST(x AS integer)"), 1000);
            assertUpdate(insert.formatted("CAST(9500 + x AS integer)"), 1000);
            assertUpdate(insert.formatted("20000 + x"), 1000);
            // The matching value does not have the type of the shredded field
            assertUpdate(insert.formatted("IF(x = 7, CAST(DOUBLE '10005' AS VARIANT), CAST(x AS VARIANT))"), 1000);
            assertThat(parquetFiles(table.getName()).stream()
                    .map(metadata -> metadata.getFileMetaData().getSchema().getType("v", "typed_value", "a", "typed_value").asPrimitiveType().getPrimitiveTypeName()))
                    .containsExactlyInAnyOrder(INT32, INT32, INT64, INT64);
            // This file does not have a column for the field
            Session unshredded = Session.builder(getSession())
                    .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_variant_shredding_mode", "DISABLED")
                    .build();
            assertUpdate(unshredded, insert.formatted("x"), 1000);

            String matchingRows = "VALUES BIGINT '10005', BIGINT '10005'";
            for (String predicate : List.of(
                    "CAST(v['a'] AS bigint) = 10005",
                    "TRY_CAST(v['a'] AS bigint) = 10005",
                    "10004 < CAST(v['a'] AS bigint) AND 10006 > CAST(v['a'] AS bigint)",
                    "CAST(v['a'] AS bigint) BETWEEN 10005 AND 10005",
                    "CAST(v['a'] AS bigint) IN (10005, 20000)",
                    "CAST(v['o']['b'] AS bigint) = 10005")) {
                assertPhysicalInputPositions(getSession(), "SELECT CAST(v['a'] AS bigint) FROM " + table.getName() + " WHERE " + predicate, matchingRows, 3000);
            }
            // The type of the predicate is not the type of the shredded fields
            assertPhysicalInputPositions(getSession(), "SELECT CAST(v['a'] AS bigint) FROM " + table.getName() + " WHERE CAST(v['a'] AS double) = 10005", matchingRows, 5000);

            String query = "SELECT CAST(v['a'] AS bigint) FROM " + table.getName() + " WHERE CAST(v['a'] AS bigint) = 10005";
            Session ignoreStatistics = Session.builder(getSession())
                    .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_ignore_statistics", "true")
                    .build();
            assertPhysicalInputPositions(ignoreStatistics, query, matchingRows, 5000);
            // The limit is for the rows that match, which are not in the first file
            assertThat(query("SELECT count(*) FROM (" + query + " LIMIT 10)")).matches("VALUES BIGINT '2'");
            assertThat((String) computeScalar("EXPLAIN " + query)).contains("variant predicates on [v['a']::bigint]");
        }
    }

    private void assertPhysicalInputPositions(Session session, String sql, String expectedValues, long expectedPositions)
    {
        assertQueryStats(
                session,
                sql,
                stats -> assertThat(stats.getPhysicalInputPositions()).as(sql).isEqualTo(expectedPositions),
                results -> assertThat(results.getMaterializedRows()).as(sql).isEqualTo(computeActual(expectedValues).getMaterializedRows()));
    }

    private long getPhysicalInputBytes(QueryId queryId)
    {
        return getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(queryId).getQueryStats().getPhysicalInputDataSize().toBytes();
    }

    private Set<String> parquetColumns(String tableName)
    {
        return parquetFiles(tableName).stream()
                .map(metadata -> metadata.getFileMetaData().getSchema())
                // OPTIMIZE adds the row lineage columns
                .map(schema -> schema.getFields().subList(0, 3).toString())
                .collect(toImmutableSet());
    }

    private List<ParquetMetadata> parquetFiles(String tableName)
    {
        return computeActual("SELECT file_path FROM \"" + tableName + "$files\"").getOnlyColumnAsSet().stream()
                .map(path -> getParquetFileMetadata(fileSystemFactory.create(SESSION).newInputFile(Location.of((String) path))))
                .collect(toImmutableList());
    }

    private void assertVariantMetrics(String tableName, String variantPath, int fieldId, long valueCount, long nullCount)
            throws IOException
    {
        long variantSize = 0;
        for (ParquetMetadata metadata : parquetFiles(tableName)) {
            for (BlockMetadata block : metadata.getBlocks()) {
                variantSize += block.columns().stream()
                        .filter(column -> column.getPath().toDotString().startsWith(variantPath + "."))
                        .mapToLong(ColumnChunkMetadata::getTotalSize)
                        .sum();
            }
        }
        assertThat(query(
                """
                SELECT sum(column_sizes[%1$s]), sum(value_counts[%1$s]), sum(null_value_counts[%1$s])
                FROM "%2$s$files"
                """.formatted(fieldId, tableName)))
                .matches("VALUES (BIGINT '%s', BIGINT '%s', BIGINT '%s')".formatted(variantSize, valueCount, nullCount));
        assertThat(SnapshotChanges.builderFor(loadTable(tableName)).build().addedDataFiles()).allSatisfy(dataFile -> {
            assertThat(dataFile.lowerBounds()).doesNotContainKey(fieldId);
            assertThat(dataFile.upperBounds()).doesNotContainKey(fieldId);
        });
    }

    @Test
    void testParquetVariantShreddingModeTableProperty()
            throws IOException
    {
        assertQueryFails(
                "CREATE TABLE test_invalid_shredding_mode (v variant) WITH (parquet_variant_shredding_mode = 'PRESERVE')",
                ".*\\QInvalid value [PRESERVE]. Valid values: [DISABLED, AUTO]\\E.*");
        assertQueryFails(
                "CREATE TABLE test_extra_shredding_property (v variant) WITH (extra_properties = MAP(ARRAY['write.parquet.shred-variants'], ARRAY['true']))",
                "\\QIllegal keys in extra_properties: [write.parquet.shred-variants]");
        Session autoSession = Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_variant_shredding_mode", "AUTO")
                .build();
        Session disabledSession = Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_variant_shredding_mode", "DISABLED")
                .build();
        try (TestTable table = newTrinoTable("test_shredding_mode_", "(v variant) WITH (parquet_variant_shredding_mode = 'AUTO')")) {
            assertThat(loadTable(table.getName()).properties()).containsEntry(PARQUET_SHRED_VARIANTS, "true");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName())).contains("parquet_variant_shredding_mode = 'AUTO'");
            // The table property wins over the catalog default, and the session property wins over the table property
            assertThat(isShreddedByInsert(getSession(), table.getName())).isTrue();
            assertThat(isShreddedByInsert(disabledSession, table.getName())).isFalse();

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES parquet_variant_shredding_mode = 'DISABLED'");
            assertThat(loadTable(table.getName()).properties()).containsEntry(PARQUET_SHRED_VARIANTS, "false");
            assertThat(isShreddedByInsert(getSession(), table.getName())).isFalse();
            assertThat(isShreddedByInsert(autoSession, table.getName())).isTrue();

            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES parquet_variant_shredding_mode = DEFAULT");
            assertThat(loadTable(table.getName()).properties()).doesNotContainKey(PARQUET_SHRED_VARIANTS);
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName())).doesNotContain("parquet_variant_shredding_mode");
            assertThat(isShreddedByInsert(getSession(), table.getName())).isFalse();
            assertThat(isShreddedByInsert(autoSession, table.getName())).isTrue();
        }
    }

    /// Replaces the rows of the table, and returns whether the new file is shredded.
    private boolean isShreddedByInsert(Session session, String tableName)
            throws IOException
    {
        assertUpdate("TRUNCATE TABLE " + tableName);
        assertUpdate(session, "INSERT INTO " + tableName + " VALUES CAST(1 AS VARIANT)", 1);
        return getOnlyParquetDataFileMetadata(tableName).getFileMetaData().getSchema().containsPath(new String[] {"v", "typed_value"});
    }

    @Test
    void testShreddedVariantWithNameMapping()
            throws IOException
    {
        // The names in a variant are case-sensitive, but the names in a struct that only looks like an unannotated variant are not
        String tableName = "test_shredded_variant_name_mapping_" + randomNameSuffix();
        Schema schema = new Schema(
                Types.NestedField.optional(1, "Event", Types.VariantType.get()),
                Types.NestedField.optional(2, "Item", Types.StructType.of(
                        Types.NestedField.optional(3, "metadata", Types.BinaryType.get()),
                        Types.NestedField.optional(4, "typed_value", Types.StructType.of(
                                Types.NestedField.optional(5, "ItemId", Types.IntegerType.get()))))),
                Types.NestedField.optional(6, "Nested", Types.StructType.of(
                        Types.NestedField.optional(7, "Event", Types.VariantType.get()),
                        Types.NestedField.optional(8, "Events", Types.ListType.ofOptional(9, Types.VariantType.get())),
                        Types.NestedField.optional(10, "EventsByName", Types.MapType.ofOptional(11, 12, Types.StringType.get(), Types.VariantType.get())))));
        Table table = createV3Table(tableName, schema);
        table.updateProperties()
                .set(DEFAULT_NAME_MAPPING, NameMappingParser.toJson(MappingUtil.create(table.schema())))
                .commit();

        MessageType fileSchema = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional group Event {
                    required binary metadata;
                    optional group typed_value {
                      required group UserId { optional int32 typed_value; }
                      required group userid { optional int32 typed_value; }
                    }
                  }
                  optional group Item {
                    optional binary metadata;
                    optional group typed_value { optional int32 ItemId; }
                  }
                  optional group Nested {
                    optional int32 Unmapped;
                    optional group Event {
                      required binary metadata;
                      optional group typed_value { required group UserId { optional int32 typed_value; } }
                    }
                    optional group Events (LIST) {
                      repeated group list {
                        optional group element {
                          required binary metadata;
                          optional group typed_value { required group UserId { optional int32 typed_value; } }
                        }
                      }
                    }
                    optional group EventsByName (MAP) {
                      repeated group key_value {
                        required binary key (STRING);
                        optional group value {
                          required binary metadata;
                          optional group typed_value { required group UserId { optional int32 typed_value; } }
                        }
                      }
                    }
                  }
                }
                """);
        Path file = Files.createDirectories(Path.of(table.location()).resolve("data")).resolve("data.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file)).withType(fileSchema).build()) {
            Group row = new SimpleGroup(fileSchema);
            Group event = row.addGroup("Event")
                    .append("metadata", Binary.fromConstantByteArray(Metadata.EMPTY_METADATA_SLICE.getBytes()))
                    .addGroup("typed_value");
            event.addGroup("UserId").append("typed_value", 1);
            event.addGroup("userid").append("typed_value", 2);
            row.addGroup("Item").addGroup("typed_value").append("ItemId", 3);
            Group nested = row.addGroup("Nested").append("Unmapped", 4);
            Group mapEntry = nested.addGroup("EventsByName").addGroup("key_value").append("key", "first");
            List<Group> nestedEvents = ImmutableList.of(
                    nested.addGroup("Event"),
                    nested.addGroup("Events").addGroup("list").addGroup("element"),
                    mapEntry.addGroup("value"));
            for (int i = 0; i < nestedEvents.size(); i++) {
                nestedEvents.get(i)
                        .append("metadata", Binary.fromConstantByteArray(Metadata.EMPTY_METADATA_SLICE.getBytes()))
                        .addGroup("typed_value").addGroup("UserId").append("typed_value", 5 + i);
            }
            writer.write(row);
        }
        table.newFastAppend()
                .appendFile(DataFiles.builder(table.spec())
                        .withPath(file.toString())
                        .withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(Files.size(file))
                        .withRecordCount(1)
                        .build())
                .commit();

        assertThat(query("SELECT CAST(event AS JSON) FROM " + tableName))
                .matches("VALUES JSON '{\"UserId\":1,\"userid\":2}'");
        assertThat(query("SELECT item.typed_value.itemid FROM " + tableName + " WHERE item.typed_value.itemid = 3"))
                .matches("VALUES 3");
        // The mapping does not list a field of the struct, or the columns of the variants. This reads the whole struct.
        assertThat(query("SELECT nested IS NULL, CAST(nested.event AS JSON), CAST(nested.events[1] AS JSON), CAST(nested.eventsbyname['first'] AS JSON) FROM " + tableName))
                .matches("VALUES (false, JSON '{\"UserId\":5}', JSON '{\"UserId\":6}', JSON '{\"UserId\":7}')");

        assertUpdate("DROP TABLE " + tableName);
    }

    private ParquetMetadata getOnlyParquetDataFileMetadata(String tableName)
    {
        BaseTable table = loadTable(tableName);
        table.refresh();
        DataFile dataFile = getOnlyElement(SnapshotChanges.builderFor(table).build().addedDataFiles());
        return getParquetFileMetadata(fileSystemFactory.create(SESSION).newInputFile(Location.of(dataFile.location())));
    }

    @Test
    void testGeometryTypeJsonSerialization()
    {
        GeometryType defaultGeomType = Types.GeometryType.of("OGC:CRS84");
        assertThat(defaultGeomType.crs()).isEqualTo("OGC:CRS84");

        GeometryType epsg3857 = Types.GeometryType.of("EPSG:3857");
        assertThat(epsg3857.crs()).isEqualTo("EPSG:3857");

        Schema schema = new Schema(
                Types.NestedField.optional(1, "geom_default", Types.GeometryType.of("OGC:CRS84")),
                Types.NestedField.optional(2, "geom_3857", Types.GeometryType.of("EPSG:3857")));
        String json = SchemaParser.toJson(schema);

        Schema parsed = SchemaParser.fromJson(json);

        Types.GeometryType parsedDefault = (Types.GeometryType) parsed.findField("geom_default").type();
        assertThat(parsedDefault.crs()).isEqualTo("OGC:CRS84");

        Types.GeometryType parsed3857 = (Types.GeometryType) parsed.findField("geom_3857").type();
        assertThat(parsed3857.crs()).isEqualTo("EPSG:3857");
    }

    @Test
    void testGeometryWithCustomSrid()
    {
        String hadoopTableName = "hadoop_geometry_srid_" + randomNameSuffix();
        Path hadoopTableLocation = dataDirectory.resolve(hadoopTableName);

        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "geom", Types.GeometryType.of("EPSG:3857")));

        HADOOP_TABLES.create(
                schema,
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                ImmutableMap.of(
                        "format-version", "3",
                        "write.format.default", "PARQUET"),
                hadoopTableLocation.toString());

        String registered = "registered_geom_srid_" + randomNameSuffix();
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')"
                .formatted(registered, hadoopTableLocation));

        assertThat(query("SELECT * FROM " + registered))
                .returnsEmptyResult();

        assertThat(query("DESCRIBE " + registered))
                .matches("VALUES (VARCHAR 'id', VARCHAR 'integer', VARCHAR '', VARCHAR ''), " +
                        "(VARCHAR 'geom', VARCHAR 'Geometry', VARCHAR '', VARCHAR '')");

        assertUpdate("INSERT INTO " + registered + " VALUES (1, ST_SetSRID(ST_GeometryFromText('POINT Z (1 2 3)'), 3857))", 1);

        assertThat(query("SELECT ST_AsEWKT(geom) FROM " + registered))
                .matches("VALUES VARCHAR 'SRID=3857;POINT Z (1 2 3)'");

        assertThat(getOnlyParquetDataFileMetadata(registered).getFileMetaData().getSchema().getType("geom").asPrimitiveType().getLogicalTypeAnnotation())
                .isEqualTo(geometryType("EPSG:3857"));

        assertUpdate("DROP TABLE " + registered);
    }

    @Test
    void testGeometryRoundTrip()
    {
        for (String format : List.of("PARQUET", "ORC", "AVRO")) {
            try (TestTable table = newTrinoTable(
                    "test_geometry_roundtrip_" + format.toLowerCase(Locale.ROOT) + "_",
                    "(id INTEGER, geom geometry) WITH (format = '" + format + "', format_version = 3)")) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, ST_GeometryFromText('POINT Z (1 2 3)'))", 1);
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, ST_GeometryFromText('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))'))", 1);

                assertThat(query("SELECT id, ST_AsEWKT(geom) FROM " + table.getName() + " ORDER BY id"))
                        .matches("VALUES " +
                                "(1, VARCHAR 'SRID=4326;POINT Z (1 2 3)'), " +
                                "(2, VARCHAR 'SRID=4326;POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))')");
            }
        }
    }

    @Test
    void testNestedGeometryRoundTrip()
    {
        for (String format : ALL_FILE_FORMATS) {
            for (NestedGeometryContainer container : nestedGeometryContainers()) {
                try (TestTable table = newTrinoTable(
                        "test_nested_geometry_roundtrip_" + container.name() + "_" + format.toLowerCase(Locale.ROOT) + "_",
                        "(id INTEGER, payload " + container.columnType() + ") WITH (format = '" + format + "', format_version = 3)")) {
                    assertUpdate("INSERT INTO " + table.getName() + " VALUES " +
                            "(1, " + container.firstValue() + "), " +
                            "(2, " + container.secondValue() + ")", 2);

                    assertThat(query("SELECT id, ST_AsEWKT(" + container.geometryExpression() + ") FROM " + table.getName() + " ORDER BY id"))
                            .matches("VALUES " +
                                    "(1, VARCHAR 'SRID=4326;POINT Z (1 2 3)'), " +
                                    "(2, VARCHAR 'SRID=4326;POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))')");
                }
            }
        }
    }

    private static List<NestedGeometryContainer> nestedGeometryContainers()
    {
        return List.of(
                new NestedGeometryContainer(
                        "row",
                        "ROW(geom geometry)",
                        "CAST(ROW(ST_GeometryFromText('POINT Z (1 2 3)')) AS ROW(geom geometry))",
                        "CAST(ROW(ST_GeometryFromText('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')) AS ROW(geom geometry))",
                        "payload.geom"),
                new NestedGeometryContainer(
                        "array",
                        "ARRAY(geometry)",
                        "ARRAY[ST_GeometryFromText('POINT Z (1 2 3)')]",
                        "ARRAY[ST_GeometryFromText('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')]",
                        "payload[1]"),
                new NestedGeometryContainer(
                        "map",
                        "MAP(VARCHAR, geometry)",
                        "map(ARRAY['geom'], ARRAY[ST_GeometryFromText('POINT Z (1 2 3)')])",
                        "map(ARRAY['geom'], ARRAY[ST_GeometryFromText('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')])",
                        "payload['geom']"));
    }

    private record NestedGeometryContainer(
            String name,
            String columnType,
            String firstValue,
            String secondValue,
            String geometryExpression) {}

    @Test
    void testGeographyRoundTrip()
    {
        for (String format : ALL_FILE_FORMATS) {
            try (TestTable table = newTrinoTable(
                    "test_geography_roundtrip_" + format.toLowerCase(Locale.ROOT) + "_",
                    "(id INTEGER, geog sphericalgeography) WITH (format = '" + format + "', format_version = 3)")) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, to_spherical_geography(ST_Point(-122.4194, 37.7749)))", 1);
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, to_spherical_geography(ST_Point(12.5, -45.25)))", 1);

                assertThat(query("SELECT id, ST_AsText(to_geometry(geog)), ST_SRID(to_geometry(geog)) FROM " + table.getName() + " ORDER BY id"))
                        .matches("VALUES " +
                                "(1, VARCHAR 'POINT (-122.4194 37.7749)', 4326), " +
                                "(2, VARCHAR 'POINT (12.5 -45.25)', 4326)");
            }
        }
    }

    @Test
    void testWriteSridMismatchFails()
    {
        try (TestTable table = newTrinoTable(
                "test_srid_mismatch_",
                "(geom geometry) WITH (format = 'PARQUET', format_version = 3)")) {
            assertThat(query("INSERT INTO " + table.getName() + " SELECT ST_SetSRID(ST_Point(1, 1), 3857)"))
                    .failure()
                    .hasMessageContaining("SRID mismatch");
        }
    }

    @Test
    void testWriteSridZeroAllowed()
    {
        try (TestTable table = newTrinoTable(
                "test_srid_zero_",
                "(geom geometry) WITH (format = 'PARQUET', format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " SELECT ST_Point(1, 1)", 1);
            assertUpdate("INSERT INTO " + table.getName() + " SELECT ST_SetSRID(ST_Point(2, 2), 4326)", 1);

            assertThat(query("SELECT ST_AsText(geom), ST_SRID(geom) FROM " + table.getName() + " ORDER BY 1"))
                    .matches("VALUES (VARCHAR 'POINT (1 1)', 4326), (VARCHAR 'POINT (2 2)', 4326)");
        }
    }

    @Test
    void testWriteSridZeroToCustomCrsFails()
    {
        String hadoopTableName = "hadoop_geometry_custom_srid_zero_" + randomNameSuffix();
        Path hadoopTableLocation = dataDirectory.resolve(hadoopTableName);

        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "geom", Types.GeometryType.of("EPSG:3857")));

        HADOOP_TABLES.create(
                schema,
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                ImmutableMap.of(
                        "format-version", "3",
                        "write.format.default", "PARQUET"),
                hadoopTableLocation.toString());

        String registered = "registered_geom_custom_srid_zero_" + randomNameSuffix();
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')"
                .formatted(registered, hadoopTableLocation));

        assertThat(query("INSERT INTO " + registered + " VALUES (1, ST_Point(1, 2))"))
                .failure()
                .hasMessageContaining("unknown SRID");

        assertUpdate("DROP TABLE " + registered);
    }

    @Test
    void testUnsupportedGeographyAlgorithm()
    {
        assertUnsupportedGeographyType(Types.GeographyType.of("OGC:CRS84", EdgeAlgorithm.VINCENTY), ".*Unsupported geography algorithm.*");
    }

    @Test
    void testUnsupportedGeographyCrs()
    {
        assertUnsupportedGeographyType(Types.GeographyType.of("EPSG:3857", EdgeAlgorithm.SPHERICAL), ".*Unsupported geography CRS.*");
    }

    private void assertUnsupportedGeographyType(Types.GeographyType geographyType, @Language("RegExp") String expectedMessageRegExp)
    {
        String hadoopTableName = "hadoop_unsupported_geog_" + randomNameSuffix();
        Path hadoopTableLocation = dataDirectory.resolve(hadoopTableName);

        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "geog", geographyType));

        HADOOP_TABLES.create(
                schema,
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                ImmutableMap.of(
                        "format-version", "3",
                        "write.format.default", "PARQUET"),
                hadoopTableLocation.toString());

        String registered = "registered_unsupported_geog_" + randomNameSuffix();
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')"
                .formatted(registered, hadoopTableLocation));
        try {
            assertQueryFails("SELECT * FROM " + registered, expectedMessageRegExp);
        }
        finally {
            assertUpdate("DROP TABLE " + registered);
        }
    }

    @Test
    void testOrcTimestampNanoWithTimeZoneFiltering()
    {
        String tableName = "test_orc_timestamp_nano_tz_filtering_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE " + tableName + " (d TIMESTAMP(9) WITH TIME ZONE, b INTEGER) WITH (format = 'ORC')");

            // Insert data with nanosecond precision
            assertUpdate("INSERT INTO " + tableName + " VALUES " +
                    "(TIMESTAMP '2024-01-15 10:00:00.000000001 UTC', 1)," +
                    "(TIMESTAMP '2024-01-15 10:59:59.999999999 UTC', 2)," +
                    "(TIMESTAMP '2024-01-15 11:00:00.000000001 UTC', 3)," +
                    "(TIMESTAMP '2024-01-15 11:30:45.123456789 UTC', 4)", 4);

            assertThat(query("SELECT d, b FROM " + tableName + " ORDER BY b"))
                    .matches("VALUES " +
                            "(TIMESTAMP '2024-01-15 10:00:00.000000001 UTC', INTEGER '1'), " +
                            "(TIMESTAMP '2024-01-15 10:59:59.999999999 UTC', INTEGER '2'), " +
                            "(TIMESTAMP '2024-01-15 11:00:00.000000001 UTC', INTEGER '3'), " +
                            "(TIMESTAMP '2024-01-15 11:30:45.123456789 UTC', INTEGER '4')");

            // Test filter at hour boundary
            assertThat(query("SELECT b FROM " + tableName + " WHERE d >= TIMESTAMP '2024-01-15 11:00:00.000000000 UTC' ORDER BY b"))
                    .matches("VALUES INTEGER '3', INTEGER '4'");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    void testUnknownType()
    {
        String tableName = "test_unknown_type" + randomNameSuffix();
        createV3Table(tableName, new Schema(Types.NestedField.optional(1, "col", Types.UnknownType.get())));

        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                .contains("col unknown");

        catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testFileFormatUnknownType(IcebergFileFormat format)
            throws Exception
    {
        String tableName = "test_format_unknown_type" + randomNameSuffix();

        Schema schema = new Schema(
                Types.NestedField.optional(1, "col_int", Types.IntegerType.get()),
                Types.NestedField.optional(2, "col_unknown", Types.UnknownType.get()),
                Types.NestedField.optional(3, "col_boolean", Types.BooleanType.get()));
        createV3Table(tableName, schema, PartitionSpec.unpartitioned(), format.name());

        Table table = loadTable(tableName);
        Record record = GenericRecord.create(table.schema());
        record.setField("col_int", 1);
        record.setField("col_unknown", null);
        record.setField("col_boolean", true);
        appendDataFile(table, format.toIceberg(), record, null);

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1, NULL, true)");
        assertThat(query("SELECT col_int FROM " + tableName + " WHERE col_unknown IS NULL"))
                .matches("VALUES 1");
        assertThat(query("SELECT col_int FROM " + tableName + " WHERE col_unknown IS NOT NULL"))
                .returnsEmptyResult();

        assertUpdate("INSERT INTO " + tableName + " VALUES (2, NULL, false)", 1);
        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1, NULL, true), (2, NULL, false)");

        catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
    }

    @Test
    void testPartitionedByUnknownType()
            throws Exception
    {
        String tableName = "test_partitioned_by_unknown_type" + randomNameSuffix();

        Schema schema = new Schema(
                Types.NestedField.optional(1, "data", Types.IntegerType.get()),
                Types.NestedField.optional(2, "part", Types.UnknownType.get()));
        createV3Table(tableName, schema, PartitionSpec.builderFor(schema).identity("part").build(), "PARQUET");

        Table icebergTable = loadTable(tableName);
        Record record = GenericRecord.create(icebergTable.schema());
        record.setField("data", 1);
        record.setField("part", null);
        appendDataFile(icebergTable, FileFormat.PARQUET, record, new PartitionData(icebergTable.spec().partitionType()));

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1, NULL)");
        assertThat(query("SELECT data FROM " + tableName + " WHERE part IS NULL"))
                .matches("VALUES 1");
        assertThat(query("SELECT data FROM " + tableName + " WHERE part IS NOT NULL"))
                .returnsEmptyResult();

        catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
    }

    @Test
    void testUnknownTypeInRowType()
            throws Exception
    {
        String tableName = "test_unknown_type_in_row" + randomNameSuffix();

        Schema schema = new Schema(
                Types.NestedField.optional(1, "col_int", Types.IntegerType.get()),
                Types.NestedField.optional(2, "col_row", Types.StructType.of(
                        Types.NestedField.optional(3, "field_int", Types.IntegerType.get()),
                        Types.NestedField.optional(4, "field_unknown", Types.UnknownType.get()))));
        createV3Table(tableName, schema, PartitionSpec.unpartitioned(), "PARQUET");

        Table icebergTable = loadTable(tableName);
        Record struct = GenericRecord.create(icebergTable.schema().findType("col_row").asStructType());
        struct.setField("field_int", 10);
        struct.setField("field_unknown", null);

        Record record = GenericRecord.create(icebergTable.schema());
        record.setField("col_int", 1);
        record.setField("col_row", struct);

        appendDataFile(icebergTable, FileFormat.PARQUET, record, new PartitionData(icebergTable.spec().partitionType()));

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1, ROW(10 AS field_int, NULL AS field_unknown))");
        assertThat(query("SELECT col_int FROM " + tableName + " WHERE col_row.field_unknown IS NULL"))
                .matches("VALUES 1");
        assertThat(query("SELECT col_int FROM " + tableName + " WHERE col_row.field_unknown IS NOT NULL"))
                .returnsEmptyResult();

        assertUpdate("INSERT INTO " + tableName + " VALUES (2, ROW(20 AS field_int, NULL AS field_unknown))", 1);

        assertThat(query("SELECT * FROM " + tableName))
                .matches("VALUES (1, ROW(10 AS field_int, NULL AS field_unknown)), (2, ROW(20 AS field_int, NULL AS field_unknown))");

        catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testDeleteFromTableWithUnknownType(IcebergFileFormat format)
            throws Exception
    {
        String tableName = "test_delete_unknown_type" + randomNameSuffix();
        Schema schema = new Schema(
                Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                Types.NestedField.optional(2, "y", Types.UnknownType.get()));
        createV3Table(tableName, schema, PartitionSpec.builderFor(schema).identity("x").build(), format.name());
        try {
            Table table = loadTable(tableName);
            for (int value : List.of(1, 2)) {
                Record record = GenericRecord.create(schema);
                record.setField("x", value);
                record.setField("y", null);
                PartitionData partition = new PartitionData(table.spec().partitionType());
                partition.set(0, value);
                appendDataFile(table, format.toIceberg(), record, partition);
            }

            assertQuery("SELECT * FROM " + tableName, "VALUES (1, NULL), (2, NULL)");
            assertUpdate("DELETE FROM " + tableName + " WHERE x = 1", 1);
            assertQuery("SELECT * FROM " + tableName, "VALUES (2, NULL)");
            assertQuery("SELECT count(*) FROM \"" + tableName + "$files\"", "VALUES 1");
            assertUpdate("DELETE FROM " + tableName, 1);
            assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
            assertQuery("SELECT count(*) FROM \"" + tableName + "$files\"", "VALUES 0");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("y unknown");
        }
        finally {
            catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testDeleteFromTablePartitionedByUnknownType(IcebergFileFormat format)
            throws Exception
    {
        String tableName = "test_delete_partitioned_by_unknown_type" + randomNameSuffix();
        Schema schema = new Schema(
                Types.NestedField.optional(1, "data", Types.IntegerType.get()),
                Types.NestedField.optional(2, "part", Types.UnknownType.get()));
        createV3Table(tableName, schema, PartitionSpec.builderFor(schema).identity("part").build(), format.name());
        try {
            Table table = loadTable(tableName);
            Record record = GenericRecord.create(schema);
            record.setField("data", 1);
            record.setField("part", null);
            appendDataFile(table, format.toIceberg(), record, new PartitionData(table.spec().partitionType()));

            assertQuery("SELECT * FROM " + tableName, "VALUES (1, NULL)");

            assertUpdate("DELETE FROM " + tableName + " WHERE part IS NOT NULL");
            assertQuery("SELECT * FROM " + tableName, "VALUES (1, NULL)");
            assertQuery("SELECT count(*) FROM \"" + tableName + "$files\"", "VALUES 1");

            assertUpdate("DELETE FROM " + tableName + " WHERE part IS NULL", 1);
            assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
            assertQuery("SELECT count(*) FROM \"" + tableName + "$files\"", "VALUES 0");
        }
        finally {
            catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testTruncateTableWithUnknownType(IcebergFileFormat format)
            throws Exception
    {
        String tableName = "test_truncate_unknown_type" + randomNameSuffix();
        Schema schema = new Schema(
                Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                Types.NestedField.optional(2, "y", Types.UnknownType.get()));
        createV3Table(tableName, schema, PartitionSpec.unpartitioned(), format.name());
        try {
            Table table = loadTable(tableName);
            Record record = GenericRecord.create(schema);
            record.setField("x", 1);
            record.setField("y", null);
            appendDataFile(table, format.toIceberg(), record, null);

            assertQuery("SELECT * FROM " + tableName, "VALUES (1, NULL)");
            assertUpdate("TRUNCATE TABLE " + tableName);
            assertQueryReturnsEmptyResult("SELECT * FROM " + tableName);
            assertQuery("SELECT count(*) FROM \"" + tableName + "$files\"", "VALUES 0");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("y unknown");
        }
        finally {
            catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testUpdateTableWithNestedUnknownType(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable(
                "test_update_nested_unknown_type",
                "(x int, z row(a int, b unknown, c row(missing unknown, value_int int))) WITH (format_version = 3, format = '" + format + "')")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, ROW(10, NULL, ROW(NULL, 7))), (2, ROW(NULL, NULL, NULL)), (3, NULL)", 3);
            assertUpdate("UPDATE " + table.getName() + " SET x = x + 10", 3);
            assertThat(query("SELECT x, z.a, z.b IS NULL, z IS NULL, z.c.value_int FROM " + table.getName()))
                    .matches("VALUES (11, 10, true, false, 7), (12, NULL, true, false, NULL), (13, NULL, true, true, NULL)");
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testCreateTableWithUnknownType(IcebergFileFormat format)
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_create_unknown_type",
                "(x int, y unknown, z row(a int, b unknown)) WITH (format_version = 3, format = '" + format + "')")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("y unknown");

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, NULL, ROW(10, NULL)), (2, NULL, NULL)", 2);
            assertThat(query("SELECT x, y IS NULL, z.a, z.b IS NULL FROM " + table.getName()))
                    .matches("VALUES (1, true, 10, true), (2, true, NULL, true)");

            String path = (String) computeScalar("SELECT file_path FROM \"" + table.getName() + "$files\"");
            var file = fileSystemFactory.create(SESSION).newInputFile(Location.of(path));
            Schema schema = loadTable(table.getName()).schema();
            if (format == IcebergFileFormat.PARQUET) {
                var physical = getParquetFileMetadata(file).getFileMetaData().getSchema();
                assertThat(physical.getFields()).extracting(field -> field.getId().intValue())
                        .containsExactly(schema.findField("x").fieldId(), schema.findField("z").fieldId());
                assertThat(physical.getType("z").asGroupType().getFields()).extracting(field -> field.getId().intValue())
                        .containsExactly(schema.findField("z.a").fieldId());
            }
            if (format == IcebergFileFormat.ORC) {
                assertThat(getOrcFooter(file).getTypes().stream()
                        .skip(1)
                        .map(type -> Integer.parseInt(type.getAttributes().get(ORC_ICEBERG_ID_KEY))))
                        .containsExactly(schema.findField("x").fieldId(), schema.findField("z").fieldId(), schema.findField("z.a").fieldId());
            }

            try (CloseableIterable<Record> records = IcebergGenerics.read(loadTable(table.getName())).build()) {
                int recordCount = 0;
                for (Record record : records) {
                    recordCount++;
                    assertThat(record.getField("y")).isNull();
                    if (record.getField("x").equals(1)) {
                        Record nested = (Record) record.getField("z");
                        assertThat(nested.getField("a")).isEqualTo(10);
                        assertThat(nested.getField("b")).isNull();
                    }
                    else {
                        assertThat(record.getField("x")).isEqualTo(2);
                        assertThat(record.getField("z")).isNull();
                    }
                }
                assertThat(recordCount).isEqualTo(2);
            }

            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertThat(query("SELECT x FROM " + table.getName()))
                    .matches("VALUES 2");
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testMergeOnUnknownType(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable("test_merge_unknown_type", "(x int, y unknown, z varchar) WITH (format_version = 3, format = '" + format + "')")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, NULL, 'a'), (2, NULL, 'b'), (3, NULL, 'c')", 3);

            assertUpdate(
                    "MERGE INTO " + table.getName() + " t USING (VALUES (1, 'x'), (2, 'y'), (4, 'w')) s(x, z) ON t.x = s.x " +
                            "WHEN MATCHED AND s.x = 1 THEN DELETE " +
                            "WHEN MATCHED THEN UPDATE SET z = s.z " +
                            "WHEN NOT MATCHED THEN INSERT (x, y, z) VALUES (s.x, NULL, s.z)",
                    3);
            assertThat(query("SELECT x, y IS NULL, z FROM " + table.getName()))
                    .matches("VALUES (2, true, VARCHAR 'y'), (3, true, VARCHAR 'c'), (4, true, VARCHAR 'w')");
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testOptimizeOnUnknownType(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable("test_optimize_unknown_type", "(x int, y unknown, z row(a int, b unknown)) WITH (format_version = 3, format = '" + format + "')")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, NULL, ROW(10, NULL))", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, NULL, ROW(20, NULL))", 1);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, NULL, NULL)", 1);
            String lineage = "SELECT x, \"$row_id\" FROM " + table.getName() + " ORDER BY x";
            var before = computeActual(lineage);
            long filesBefore = (long) computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\"");

            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE optimize");
            assertThat(computeActual(lineage)).isEqualTo(before);
            assertThat((long) computeScalar("SELECT count(*) FROM \"" + table.getName() + "$files\""))
                    .isLessThan(filesBefore);
            assertThat(query("SELECT x, y IS NULL, z.a FROM " + table.getName()))
                    .matches("VALUES (1, true, 10), (2, true, 20), (3, true, NULL)");
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testSortedByWithUnknownType(IcebergFileFormat format)
            throws Exception
    {
        // The unknown column precedes the sort column, so sort channels shift when unknown is omitted from files
        try (TestTable table = newTrinoTable("test_sorted_unknown_type", "(y unknown, x int, z row(a unknown, b int)) WITH (format_version = 3, format = '" + format + "')")) {
            // The SQL sorted_by parser accepts only top-level names.
            loadTable(table.getName()).replaceSortOrder().asc("y").asc("z.b").asc("x").commit();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (NULL, 3, ROW(NULL, 15)), (NULL, 1, ROW(NULL, 10)), (NULL, 2, ROW(NULL, 20))", 3);
            assertThat(query("SELECT x, z.b FROM " + table.getName()))
                    .matches("VALUES (1, 10), (2, 20), (3, 15)");
            assertQuery("SELECT count(*) FROM \"" + table.getName() + "$files\"", "VALUES 1");
            try (CloseableIterable<Record> records = IcebergGenerics.read(loadTable(table.getName())).build()) {
                assertThat(records).extracting(record -> record.getField("x")).containsExactly(1, 3, 2);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(IcebergFileFormat.class)
    void testPartitionedByUnknownTypeWrite(IcebergFileFormat format)
    {
        try (TestTable table = newTrinoTable("test_partition_by_unknown_type", "(x int, y unknown) WITH (format_version = 3, format = '" + format + "', partitioning = ARRAY['y'])")) {
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("partitioning = ARRAY['y']");

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, NULL), (2, NULL)", 2);
            assertThat(query("SELECT x, y IS NULL FROM " + table.getName()))
                    .matches("VALUES (1, true), (2, true)");
            assertThat(query("SELECT x FROM " + table.getName() + " WHERE y IS NULL"))
                    .matches("VALUES 1, 2");
            assertThat(query("SELECT partition.y IS NULL, record_count FROM \"" + table.getName() + "$partitions\""))
                    .matches("VALUES (true, BIGINT '2')");
        }
    }

    @Test
    void testAnalyzeUnknownType()
            throws Exception
    {
        String tableName = "test_analyze_unknown_type" + randomNameSuffix();
        createV3Table(tableName, new Schema(
                Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                Types.NestedField.optional(2, "y", Types.UnknownType.get())));

        Session session = Session.builder(getSession())
                .setCatalogSessionProperty("iceberg", "collect_extended_statistics_on_write", "false")
                .build();
        assertUpdate(session, "INSERT INTO " + tableName + " VALUES (1, NULL)", 1);
        assertThat(computeActual("SHOW STATS FOR " + tableName).project("column_name", "distinct_values_count").getMaterializedRows())
                .extracting(MaterializedRow::getFields)
                .contains(Arrays.asList("x", null));

        assertUpdate("ANALYZE " + tableName);
        assertThat(computeActual("SHOW STATS FOR " + tableName).project("column_name", "distinct_values_count").getMaterializedRows())
                .extracting(MaterializedRow::getFields)
                .containsExactlyInAnyOrder(
                        Arrays.asList("x", 1.0),
                        Arrays.asList("y", 0.0),
                        Arrays.asList(null, null));

        catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
    }

    @Test
    void testRefreshMaterializedViewWithUnknownType()
    {
        String view = "test_unknown_mv_" + randomNameSuffix();
        try (TestTable table = newTrinoTable("test_unknown_source", "(id int) WITH (format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2", 2);
            assertUpdate("CREATE MATERIALIZED VIEW " + view + " WITH (format_version = 3) AS SELECT ROW(id AS a, NULL AS b) AS r FROM " + table.getName());
            try {
                assertUpdate("REFRESH MATERIALIZED VIEW " + view, 2);
                assertThat(query("SELECT r.a, r.b IS NULL FROM " + view))
                        .matches("VALUES (1, true), (2, true)");
            }
            finally {
                assertUpdate("DROP MATERIALIZED VIEW " + view);
            }
        }
    }

    @Test
    void testUnsupportedCreateTableAsSelectUnknownType()
    {
        assertThat(query("CREATE TABLE test_unknown_ctas_" + randomNameSuffix() + " WITH (format_version = 3) AS SELECT 1 x, ARRAY[] y"))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("Writing unknown type");
    }

    @Test
    void testUnknownTypeRequiresVersion3()
    {
        assertThat(query("CREATE TABLE test_unknown_v2_" + randomNameSuffix() + " (x int, y unknown) WITH (format_version = 2)"))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Iceberg UNKNOWN requires format version 3 or higher");
    }

    @Test
    void testUnknownTypeMustBeNullable()
    {
        assertThat(query("CREATE TABLE test_unknown_required_" + randomNameSuffix() + " (x int, y unknown NOT NULL) WITH (format_version = 3)"))
                .failure()
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Iceberg UNKNOWN columns must be nullable");
    }

    @Test
    void testUnsupportedUnknownTypeShapes()
    {
        for (String columns : List.of("x unknown", "x row(a unknown)", "x array(unknown)", "x map(unknown, integer)", "x map(integer, unknown)")) {
            assertThat(query("CREATE TABLE test_unknown_shape_" + randomNameSuffix() + " (" + columns + ") WITH (format_version = 3)"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Writing unknown type");
        }
    }

    @Test
    void testAlterTableWithUnknownType()
    {
        try (TestTable table = newTrinoTable("test_alter_unknown", "(x int, y unknown, z row(a int, b unknown)) WITH (format_version = 3)")) {
            assertThat(query("ALTER TABLE " + table.getName() + " ADD COLUMN c array(unknown)"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED);
            assertThat(query("ALTER TABLE " + table.getName() + " DROP COLUMN z.a"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED);
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN z");
            assertThat(query("ALTER TABLE " + table.getName() + " DROP COLUMN x"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, NULL)", 1);
        }
    }

    @Test
    void testDeleteWithUnsupportedUnknownType()
    {
        try (TestTable table = newTrinoTable("test_delete_unknown_array", "(x int) WITH (format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2", 2);
            // An external engine can add a column that Trino cannot write.
            loadTable(table.getName()).updateSchema()
                    .addColumn("y", Types.ListType.ofOptional(3, Types.UnknownType.get()))
                    .commit();
            assertThat(query("INSERT INTO " + table.getName() + " VALUES (3, NULL)"))
                    .failure()
                    .hasErrorCode(NOT_SUPPORTED);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertThat(query("SELECT x FROM " + table.getName())).matches("VALUES 2");
        }
    }

    @Test
    void testUnsupportedWriteUnknownTypeInCollection()
    {
        String tableName = "test_unsupported_unknown_in_array" + randomNameSuffix();
        createV3Table(tableName, new Schema(
                Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                Types.NestedField.optional(2, "y", Types.ListType.ofOptional(3, Types.UnknownType.get()))));

        assertQueryFails("INSERT INTO " + tableName + " VALUES (1, NULL)", ".*Writing unknown type in array, map, or a table or row.*");

        catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
    }

    @Test
    void testCreateOrReplaceTableWithUnknownType()
    {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                Types.NestedField.optional(2, "y", Types.UnknownType.get()));
        testCreateOrReplaceTableWithUnknownType(schema, PartitionSpec.unpartitioned());
        testCreateOrReplaceTableWithUnknownType(schema, PartitionSpec.builderFor(schema).identity("y").build());
    }

    private void testCreateOrReplaceTableWithUnknownType(Schema schema, PartitionSpec partitionSpec)
    {
        String tableName = "test_replace_unknown_type" + randomNameSuffix();
        createV3Table(tableName, schema, partitionSpec, "parquet");

        assertUpdate("CREATE OR REPLACE TABLE " + tableName + " AS SELECT 1 x", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES 2", 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES 1, 2");
        assertQuery("SELECT count(*) FROM \"" + tableName + "$files\"", "VALUES 2");

        catalog.dropTable(SESSION, new SchemaTableName("tpch", tableName));
    }

    private static void appendDataFile(Table table, FileFormat format, Record record, StructLike partition)
            throws IOException
    {
        appendDataFile(table, format, List.of(record), partition);
    }

    private static void appendDataFile(Table table, FileFormat format, List<Record> records, StructLike partition)
            throws IOException
    {
        String dataPath = Path.of(table.location()).resolve("data")
                .resolve(UUID.randomUUID() + "." + format.name().toLowerCase(ENGLISH))
                .toString();
        EncryptedOutputFile outputFile = encryptedOutput(table.io().newOutputFile(dataPath), EncryptionKeyMetadata.EMPTY);
        try (DataWriter<Record> writer = FormatModelRegistry.dataWriteBuilder(format, Record.class, outputFile)
                .schema(table.schema())
                .spec(table.spec())
                .partition(partition)
                .build()) {
            for (Record record : records) {
                writer.write(record);
            }
            writer.close();
            table.newFastAppend().appendFile(writer.toDataFile()).commit();
        }
    }

    private Table createV3Table(String tableName, Schema schema)
    {
        return createV3Table(tableName, schema, PartitionSpec.unpartitioned(), "parquet");
    }

    private Table createV3Table(String tableName, Schema schema, PartitionSpec partitionSpec, String fileFormat)
    {
        SchemaTableName schemaTableName = new SchemaTableName(getSession().getSchema().orElseThrow(), tableName);
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        schema,
                        partitionSpec,
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of(FORMAT_VERSION, "3", DEFAULT_FILE_FORMAT, fileFormat))
                .commitTransaction();
        return loadTable(schemaTableName.getTableName());
    }
}
