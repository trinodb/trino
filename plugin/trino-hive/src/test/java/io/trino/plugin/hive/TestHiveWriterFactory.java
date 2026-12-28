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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.AcidOperation;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.SortingColumn;
import io.trino.metastore.Table;
import io.trino.orc.OrcWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.acid.AcidTransaction;
import io.trino.plugin.hive.metastore.HivePageSinkMetadata;
import io.trino.plugin.hive.metastore.HivePageSinkMetadataProvider;
import io.trino.plugin.hive.orc.OrcFileWriterFactory;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SchemaTableName;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createTinyintsBlock;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.metastore.SortingColumn.Order.ASCENDING;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_INVALID_METADATA;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.PAGE_SORTER;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.HiveWriterFactory.computeNonTransactionalBucketedFilename;
import static io.trino.plugin.hive.HiveWriterFactory.computeTransactionalBucketedFilename;
import static io.trino.plugin.hive.HiveWriterFactory.setSchemeToFileIfAbsent;
import static io.trino.plugin.hive.LocationHandle.WriteMode.DIRECT_TO_TARGET_EXISTING_DIRECTORY;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.metastore.file.TestingFileHiveMetastore.createTestingFileHiveMetastore;
import static io.trino.plugin.hive.orc.OrcFileWriter.computeBucketValue;
import static io.trino.spi.connector.ConnectorMergeSink.DELETE_OPERATION_NUMBER;
import static io.trino.spi.connector.ConnectorMergeSink.INSERT_OPERATION_NUMBER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.apache.hadoop.hive.ql.exec.Utilities.getBucketIdFromFile;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHiveWriterFactory
{
    @Test
    public void testMergeWriterOnSortedAcidTableDoesNotWrapWithSortingFileWriter()
    {
        HiveWriterFactory writerFactory = createWriterFactory(
                new AcidTransaction(AcidOperation.MERGE, 1L, 7L),
                ImmutableList.of(new SortingColumn("value", ASCENDING)));

        HiveWriter writer = writerFactory.createWriter(new Page(1), 0, OptionalInt.of(0));
        assertThat(writer.getFileWriter()).isInstanceOf(MergeFileWriter.class);

        int bucket = computeBucketValue(0, 0);
        Page mergePage = new Page(
                createLongsBlock(null, 42L),
                createTinyintsBlock(DELETE_OPERATION_NUMBER, INSERT_OPERATION_NUMBER),
                RunLengthEncodedBlock.create(INTEGER, 0L, 2),
                RowBlock.fromFieldBlocks(2, new Block[] {
                        createLongsBlock(3L, 0L),
                        createIntsBlock(bucket, bucket),
                        createLongsBlock(1L, 0L),
                }));
        writer.append(mergePage);
        writer.commit();

        MergeFileWriter mergeFileWriter = (MergeFileWriter) writer.getFileWriter();
        PartitionUpdateAndMergeResults results = mergeFileWriter.getPartitionUpdateAndMergeResults(writer.getPartitionUpdate());
        assertThat(results.deleteRowCount()).isEqualTo(1);
        assertThat(results.insertRowCount()).isEqualTo(1);
    }

    @Test
    public void testInsertWriterOnSortedTableWrapsWithSortingFileWriter()
    {
        HiveWriterFactory writerFactory = createWriterFactory(
                NO_ACID_TRANSACTION,
                ImmutableList.of(new SortingColumn("value", ASCENDING)));

        HiveWriter writer = writerFactory.createWriter(new Page(1), 0, OptionalInt.of(0));
        assertThat(writer.getFileWriter()).isInstanceOf(SortingFileWriter.class);
        writer.rollback();
    }

    @Test
    public void testInsertWriterWithMissingSortingColumn()
    {
        HiveWriterFactory writerFactory = createWriterFactory(
                NO_ACID_TRANSACTION,
                ImmutableList.of(new SortingColumn("missing_col", ASCENDING)));

        assertTrinoExceptionThrownBy(() -> writerFactory.createWriter(new Page(1), 0, OptionalInt.of(0)))
                .hasErrorCode(HIVE_INVALID_METADATA)
                .hasMessage("Sorting column 'missing_col' does not exist in table 'test_schema.test_table'");
    }

    private static HiveWriterFactory createWriterFactory(AcidTransaction transaction, List<SortingColumn> sortedBy)
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        HiveMetastore metastore = createTestingFileHiveMetastore(fileSystemFactory, Location.of("memory:///metastore"));
        Location tableLocation = Location.of("memory:///data/test_table");
        Table table = Table.builder()
                .setDatabaseName("test_schema")
                .setTableName("test_table")
                .setOwner(Optional.empty())
                .setTableType(MANAGED_TABLE.name())
                .setDataColumns(ImmutableList.of(new Column("value", HIVE_LONG, Optional.empty(), ImmutableMap.of())))
                .setParameters(ImmutableMap.of("transactional", "true"))
                .withStorage(storage -> storage
                        .setStorageFormat(ORC.toStorageFormat())
                        .setLocation(tableLocation.toString()))
                .build();

        return new HiveWriterFactory(
                ImmutableSet.of(new OrcFileWriterFactory(
                        TESTING_TYPE_MANAGER,
                        new NodeVersion("test"),
                        new FileFormatDataSourceStats(),
                        new OrcWriterOptions(),
                        fileSystemFactory)),
                fileSystemFactory,
                "test_schema",
                "test_table",
                false,
                transaction,
                ImmutableList.of(createBaseColumn("value", 0, HIVE_LONG, BIGINT, REGULAR, Optional.empty())),
                ORC,
                ORC,
                ImmutableMap.of(),
                OptionalInt.of(2),
                sortedBy,
                new LocationHandle(tableLocation, tableLocation, DIRECT_TO_TARGET_EXISTING_DIRECTORY),
                new HiveLocationService(fileSystemFactory, new HiveConfig()),
                SESSION.getQueryId(),
                new HivePageSinkMetadataProvider(
                        new HivePageSinkMetadata(new SchemaTableName("test_schema", "test_table"), Optional.of(table), ImmutableMap.of()),
                        metastore),
                TESTING_TYPE_MANAGER,
                PAGE_SORTER,
                DataSize.of(1, MEGABYTE),
                10,
                SESSION,
                new HiveWriterStats(),
                false,
                "");
    }

    @Test
    public void testComputeBucketedFileName()
    {
        String name = computeNonTransactionalBucketedFilename("20180102_030405_00641_x1y2z", 1234);
        assertThat(name).matches("001234_0_.*_20180102_030405_00641_x1y2z");
        assertThat(getBucketIdFromFile(name)).isEqualTo(1234);

        name = computeTransactionalBucketedFilename(1234);
        assertThat(name).isEqualTo("001234_0");
        assertThat(getBucketIdFromFile(name)).isEqualTo(1234);
    }

    @Test
    public void testSetsSchemeToFile()
    {
        String pathWithoutScheme = "/simple/file/path";
        String result = setSchemeToFileIfAbsent(Location.of(pathWithoutScheme)).toString();
        assertThat(result).isEqualTo("file:///simple/file/path");
        URI resultUri = new Path(result).toUri();
        assertThat(resultUri.getScheme()).isEqualTo("file");
        assertThat(resultUri.getPath()).isEqualTo("/simple/file/path");

        String pathWithScheme = "s3://simple/file/path";
        result = setSchemeToFileIfAbsent(Location.of(pathWithScheme)).toString();
        assertThat(result).isEqualTo(pathWithScheme);
        resultUri = new Path(result).toUri();
        assertThat(resultUri.getScheme()).isEqualTo("s3");
        assertThat(resultUri.getPath()).isEqualTo("/file/path");

        String pathWithEmptySpaces = "/simple/file 1/path";
        result = setSchemeToFileIfAbsent(Location.of(pathWithEmptySpaces)).toString();
        assertThat(result).isEqualTo("file:///simple/file 1/path");
        resultUri = new Path(result).toUri();
        assertThat(resultUri.getScheme()).isEqualTo("file");
        assertThat(resultUri.getPath()).isEqualTo("/simple/file 1/path");

        String pathWithEmptySpacesAndScheme = "s3://simple/file 1/path";
        result = setSchemeToFileIfAbsent(Location.of(pathWithEmptySpacesAndScheme)).toString();
        assertThat(result).isEqualTo(pathWithEmptySpacesAndScheme);
        resultUri = new Path(result).toUri();
        assertThat(resultUri.getScheme()).isEqualTo("s3");
        assertThat(resultUri.getPath()).isEqualTo("/file 1/path");

        String pathWithAtSign = "/tmp/user@example.com";
        result = setSchemeToFileIfAbsent(Location.of(pathWithAtSign)).toString();
        assertThat(result).isEqualTo("file:///tmp/user@example.com");
        resultUri = new Path(result).toUri();
        assertThat(resultUri.getScheme()).isEqualTo("file");
        assertThat(resultUri.getPath()).isEqualTo("/tmp/user@example.com");
    }
}
