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

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.iceberg.catalog.TableMetadataReader;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.spi.NodeVersion;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.security.PrincipalType;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.Duration.ZERO;
import static io.trino.plugin.hive.metastore.file.TestingFileHiveMetastore.createTestingFileHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.TABLE_STATISTICS_READER;
import static io.trino.plugin.iceberg.IcebergTestUtils.getTrinoCatalog;
import static io.trino.plugin.iceberg.delete.DeletionVectorWriter.UNSUPPORTED_DELETION_VECTOR_WRITER;
import static io.trino.spi.StandardErrorCode.UNSUPPORTED_TABLE_TYPE;
import static io.trino.spi.connector.PointerType.TARGET_ID;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestIcebergMetadata
{
    @Test
    void testSetMaterializedViewCommentRethrowsTrinoException(@TempDir Path tempDir)
    {
        TestContext context = createContext(tempDir);
        SchemaTableName missingView = new SchemaTableName("test", "missing_mv");

        assertThatThrownBy(() -> context.metadata().setMaterializedViewComment(SESSION, missingView, Optional.of("comment")))
                .isInstanceOf(ViewNotFoundException.class);
        assertThatThrownBy(() -> context.metadata().setMaterializedViewColumnComment(SESSION, missingView, "col", Optional.of("comment")))
                .isInstanceOf(ViewNotFoundException.class);

        SchemaTableName regularTable = createTableWithoutSnapshot(context.catalog(), "regular_table");
        assertTrinoExceptionThrownBy(() -> context.metadata().setMaterializedViewComment(SESSION, regularTable, Optional.of("comment")))
                .hasErrorCode(UNSUPPORTED_TABLE_TYPE);
        assertTrinoExceptionThrownBy(() -> context.metadata().setMaterializedViewColumnComment(SESSION, regularTable, "id", Optional.of("comment")))
                .hasErrorCode(UNSUPPORTED_TABLE_TYPE);
    }

    // Metadata that queries do not share belongs to the transaction already, so reading another snapshot does not copy it
    @Test
    void testReadOtherSnapshotOfMetadataThatIsNotShared(@TempDir Path tempDir)
    {
        TestContext context = createContext(tempDir);
        SchemaTableName tableName = new SchemaTableName("test", "not_shared");
        Transaction transaction = context.catalog().newCreateTableTransaction(
                SESSION,
                tableName,
                new Schema(optional(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                Optional.of(context.catalog().defaultTableLocation(SESSION, tableName)),
                ImmutableMap.of(FORMAT_VERSION, "2"));
        transaction.newFastAppend().commit();
        long snapshotId = transaction.table().currentSnapshot().snapshotId();
        transaction.newFastAppend().commit();
        transaction.commitTransaction();

        IcebergTableHandle table = (IcebergTableHandle) context.metadata().getTableHandle(
                SESSION, tableName, Optional.empty(), Optional.of(new ConnectorTableVersion(TARGET_ID, BIGINT, snapshotId)));
        BaseTable icebergTable = (BaseTable) context.metadata().getIcebergTable(SESSION, table);
        assertThat(icebergTable.currentSnapshot().snapshotId()).isNotEqualTo(snapshotId);
        assertThat(icebergTable.operations().current()).isSameAs(context.catalog().loadTable(SESSION, tableName).operations().current());
    }

    private static SchemaTableName createTableWithoutSnapshot(TrinoCatalog catalog, String tableName)
    {
        SchemaTableName schemaTableName = new SchemaTableName("test", tableName);
        Schema schema = new Schema(optional(1, "id", Types.IntegerType.get()));
        catalog.newCreateTableTransaction(
                        SESSION,
                        schemaTableName,
                        schema,
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.of(catalog.defaultTableLocation(SESSION, schemaTableName)),
                        ImmutableMap.of(FORMAT_VERSION, "2"))
                .commitTransaction();
        return schemaTableName;
    }

    private static TestContext createContext(Path tempDir)
    {
        TrinoFileSystemFactory fileSystemFactory = new LocalFileSystemFactory(tempDir);
        HiveMetastore metastore = createTestingFileHiveMetastore(fileSystemFactory, Location.of("local:///"));
        metastore.createDatabase(Database.builder()
                .setDatabaseName("test")
                .setOwnerName(Optional.of("test"))
                .setOwnerType(Optional.of(PrincipalType.USER))
                .build());
        TrinoCatalog catalog = getTrinoCatalog(metastore, fileSystemFactory, "iceberg");
        return new TestContext(catalog, createMetadata(fileSystemFactory, catalog));
    }

    private static IcebergMetadata createMetadata(TrinoFileSystemFactory fileSystemFactory, TrinoCatalog catalog)
    {
        return new IcebergMetadata(
                new CatalogName("iceberg"),
                TESTING_TYPE_MANAGER,
                jsonCodec(CommitTaskData.class),
                catalog,
                new DefaultIcebergFileSystemFactory(fileSystemFactory),
                TABLE_STATISTICS_READER,
                new TableStatisticsWriter(new NodeVersion("test-version")),
                UNSUPPORTED_DELETION_VECTOR_WRITER,
                Optional.empty(),
                false,
                new OrcReaderConfig().toOrcReaderOptions(),
                new ParquetReaderConfig().toParquetReaderOptions(),
                _ -> false,
                newDirectExecutorService(),
                directExecutor(),
                newDirectExecutorService(),
                newDirectExecutorService(),
                0,
                ZERO,
                ConnectorExpressionEvaluator.NO_OP,
                NdvSketchAlgorithm.THETA,
                TableMetadataReader.uncached());
    }

    private record TestContext(
            TrinoCatalog catalog,
            IcebergMetadata metadata) {}
}
