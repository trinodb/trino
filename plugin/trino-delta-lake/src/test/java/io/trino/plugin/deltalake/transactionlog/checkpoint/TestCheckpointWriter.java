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
package io.trino.plugin.deltalake.transactionlog.checkpoint;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.hdfs.HdfsFileSystemFactory;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.DeltaLakeColumnMetadata;
import io.trino.plugin.deltalake.DeltaLakeConfig;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.DeletionVectorEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.RemoveFileEntry;
import io.trino.plugin.deltalake.transactionlog.TransactionEntry;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeJsonFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeParquetFileStatistics;
import io.trino.plugin.hive.parquet.TrinoParquetDataSource;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.hdfs.HdfsTestUtils.HDFS_ENVIRONMENT;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_STATS;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeParquetStatisticsUtils.convertParquetToJsonStatistics;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractPartitionColumns;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractSchema;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.DELETION_VECTORS_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.addFileEntry;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.metadataEntry;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.protocolEntry;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.removeFileEntry;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.ADD;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.METADATA;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.PROTOCOL;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.REMOVE;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.TRANSACTION;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.util.DateTimeUtils.parseDate;
import static java.math.RoundingMode.HALF_UP;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

public class TestCheckpointWriter
{
    private final TypeManager typeManager = TESTING_TYPE_MANAGER;
    private final CheckpointSchemaManager checkpointSchemaManager = new CheckpointSchemaManager(typeManager);

    @Test
    public void testDeletionVectorRoundtrip()
            throws IOException
    {
        assertDeletionVectorRoundtrip(false, ImmutableMap.of("delta.enableDeletionVectors", "true"));
    }

    @Test
    public void testRestoredFileWithoutDeletionVectorRoundtrip()
            throws IOException
    {
        assertDeletionVectorRoundtrip(true, ImmutableMap.of("delta.enableDeletionVectors", "true"));
    }

    @Test
    public void testDeletionVectorRoundtripWithPropertyDisabled()
            throws IOException
    {
        assertDeletionVectorRoundtrip(false, ImmutableMap.of("delta.enableDeletionVectors", "false"));
        assertDeletionVectorRoundtrip(true, ImmutableMap.of("delta.enableDeletionVectors", "false"));
        assertDeletionVectorRoundtrip(false, ImmutableMap.of());
        assertDeletionVectorRoundtrip(true, ImmutableMap.of());
    }

    @Test
    public void testCheckpointWriteReadJsonRoundtrip()
            throws IOException
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format(
                        "metadataFormatProvider",
                        ImmutableMap.of(
                                "formatOptionX", "blah",
                                "fomatOptionY", "plah")),
                """
                {
                  "type": "struct",
                  "fields": [
                    {"name": "part_key", "type": "double", "nullable": true, "metadata": {}},
                    {"name": "ts", "type": "timestamp", "nullable": true, "metadata": {}},
                    {"name": "ts_ntz", "type": "timestamp_ntz", "nullable": true, "metadata": {}},
                    {"name": "str", "type": "string", "nullable": true, "metadata": {}},
                    {"name": "dec_short", "type": "decimal(5,1)", "nullable": true, "metadata": {}},
                    {"name": "dec_long", "type": "decimal(25,3)", "nullable": true, "metadata": {}},
                    {"name": "l", "type": "long", "nullable": true, "metadata": {}},
                    {"name": "in", "type": "integer", "nullable": true, "metadata": {}},
                    {"name": "sh", "type": "short", "nullable": true, "metadata": {}},
                    {"name": "byt", "type": "byte", "nullable": true, "metadata": {}},
                    {"name": "fl", "type": "float", "nullable": true, "metadata": {}},
                    {"name": "dou", "type": "double", "nullable": true, "metadata": {}},
                    {"name": "bool", "type": "boolean", "nullable": true, "metadata": {}},
                    {"name": "bin", "type": "binary", "nullable": true, "metadata": {}},
                    {"name": "dat", "type": "date", "nullable": true, "metadata": {}},
                    {"name": "arr", "type": {"type": "array", "elementType": "integer", "containsNull": true}, "nullable": true, "metadata": {}},
                    {"name": "m", "type": {"type": "map", "keyType": "integer", "valueType": "string", "valueContainsNull": true}, "nullable": true, "metadata": {}},
                    {"name": "row", "type": {
                        "type": "struct",
                        "fields": [
                          {"name": "s1", "type": "integer", "nullable": true, "metadata": {}},
                          {"name": "s2", "type": "string", "nullable": true, "metadata": {}}
                        ]}, "nullable": true, "metadata": {}}
                  ]
                }""",
                ImmutableList.of("part_key"),
                ImmutableMap.of(
                        "delta.checkpoint.writeStatsAsStruct", "false",
                        "configOption1", "blah",
                        "configOption2", "plah"),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(10, 20, Optional.of(ImmutableSet.of()), Optional.of(ImmutableSet.of()));
        TransactionEntry transactionEntry = new TransactionEntry("appId", 1, 1001);
        AddFileEntry addFileEntryJsonStats = new AddFileEntry(
                "addFilePathJson",
                ImmutableMap.of("part_key", "7.0"),
                1000,
                1001,
                true,
                Optional.of(
                        """
                        {
                          "numRecords": 20,
                          "minValues": {
                            "ts": "2960-10-31T01:00:00.000Z",
                            "ts_ntz": "2020-01-01T01:02:03.123",
                            "str": "a",
                            "dec_short": 10.1,
                            "dec_long": 111111111111.123,
                            "l": 1000000000,
                            "in": 100000,
                            "sh": 100,
                            "byt": 10,
                            "fl": 0.100,
                            "dou": 0.101,
                            "dat": "2000-01-01",
                            "row": {
                              "s1": 1,
                              "s2": "a"
                            }
                          },
                          "maxValues": {
                            "ts": "2960-10-31T02:00:00.000Z",
                            "ts_ntz": "3000-01-01T01:02:03.123",
                            "str": "z",
                            "dec_short": 20.1,
                            "dec_long": 222222222222.123,
                            "l": 2000000000,
                            "in": 200000,
                            "sh": 200,
                            "byt": 20,
                            "fl": 0.200,
                            "dou": 0.202,
                            "dat": "3000-01-01",
                            "row": {
                              "s1": 1,
                              "s2": "a"
                            }
                          },
                          "nullCount": {
                            "ts": 1,
                            "str": 2,
                            "dec_short": 3,
                            "dec_long": 4,
                            "l": 5,
                            "in": 6,
                            "sh": 7,
                            "byt": 8,
                            "fl": 9,
                            "dou": 10,
                            "bool": 11,
                            "bin": 12,
                            "dat": 13,
                            "arr": 0,
                            "m": 14,
                            "row": {
                              "s1": 0,
                              "s2": 15
                            }
                          }
                        }"""),
                Optional.empty(),
                ImmutableMap.of(
                        "someTag", "someValue",
                        "otherTag", "otherValue"),
                Optional.empty());

        RemoveFileEntry removeFileEntry = new RemoveFileEntry(
                "removeFilePath",
                ImmutableMap.of("part_key", "7.0"),
                1000,
                true,
                Optional.empty());

        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(transactionEntry),
                ImmutableSet.of(addFileEntryJsonStats),
                ImmutableSet.of(removeFileEntry));

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");

        File targetFile = Files.createTempFile("testCheckpointWriteReadRoundtrip-", ".checkpoint.parquet").toFile();
        targetFile.deleteOnExit();

        String targetPath = "file://" + targetFile.getAbsolutePath();
        targetFile.delete(); // file must not exist when writer is called
        writer.write(entries, createOutputFile(targetPath));

        ImmutableMap<String, Type> columnTypeMapping = extractSchema(metadataEntry, protocolEntry, typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));

        CheckpointEntries readEntries = readCheckpoint(targetPath, metadataEntry, protocolEntry, true);
        assertThat(readEntries.transactionEntries()).isEqualTo(entries.transactionEntries());
        assertThat(readEntries.removeFileEntries()).isEqualTo(entries.removeFileEntries());
        assertThat(readEntries.metadataEntry()).isEqualTo(entries.metadataEntry());
        assertThat(readEntries.protocolEntry()).isEqualTo(entries.protocolEntry());
        assertThat(readEntries.addFileEntries().stream().map(x -> makeComparable(columnTypeMapping, x)).collect(toImmutableSet()))
                .isEqualTo(entries.addFileEntries().stream().map(x -> makeComparable(columnTypeMapping, x)).collect(toImmutableSet()));
    }

    @Test
    public void testCheckpointWriteReadVariantInRowStatistics(@TempDir Path directory)
            throws IOException
    {
        MetadataEntry metadataEntry = MetadataEntry.builder()
                .setSchemaString(
                        """
                        {
                          "type": "struct",
                          "fields": [
                            {"name": "id", "type": "integer", "nullable": true, "metadata": {}},
                            {"name": "v", "type": "variant", "nullable": true, "metadata": {}},
                            {"name": "row", "type": {
                                "type": "struct",
                                "fields": [
                                  {"name": "s", "type": "integer", "nullable": true, "metadata": {}},
                                  {"name": "v", "type": "variant", "nullable": true, "metadata": {}}
                                ]}, "nullable": true, "metadata": {}}
                          ]
                        }""")
                .setPartitionColumns(ImmutableList.of())
                .setConfiguration(ImmutableMap.of(
                        "delta.checkpoint.writeStatsAsJson", "false",
                        "delta.checkpoint.writeStatsAsStruct", "true"))
                .build();
        ProtocolEntry protocolEntry = new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of("variantType")), Optional.of(ImmutableSet.of("variantType")));
        // Other writers collect min and max of the remaining fields when a row contains a variant
        AddFileEntry addFileEntry = new AddFileEntry(
                "path",
                ImmutableMap.of(),
                1000,
                1001,
                true,
                Optional.of(
                        """
                        {
                          "numRecords": 20,
                          "minValues": {"id": 1, "row": {"s": 2}},
                          "maxValues": {"id": 3, "row": {"s": 4}},
                          "nullCount": {"id": 0, "v": 5, "row": {"s": 6, "v": 7}}
                        }"""),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        String checkpointPath = writeCheckpoint(
                new CheckpointWriter(typeManager, checkpointSchemaManager, "test"),
                new CheckpointEntries(metadataEntry, protocolEntry, ImmutableSet.of(), ImmutableSet.of(addFileEntry), ImmutableSet.of()),
                directory.resolve("variant.checkpoint.parquet"));

        Map<String, Type> columnTypeMapping = extractSchema(metadataEntry, protocolEntry, typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));
        DeltaLakeJsonFileStatistics statistics = toJsonStatistics(columnTypeMapping, readCheckpoint(checkpointPath, metadataEntry, protocolEntry, true));
        assertThat(statistics.getMinValues()).contains(ImmutableMap.of("id", 1L));
        assertThat(statistics.getMaxValues()).contains(ImmutableMap.of("id", 3L));
        assertThat(statistics.getNullCount()).contains(ImmutableMap.of("id", 0L, "v", 5L, "row", ImmutableMap.of("s", 6L, "v", 7L)));
    }

    @Test
    public void testCheckpointWriteReadParquetStatisticsRoundtrip()
            throws IOException
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format(
                        "metadataFormatProvider",
                        ImmutableMap.of(
                                "formatOptionX", "blah",
                                "fomatOptionY", "plah")),
                """
                {
                  "type": "struct",
                  "fields": [
                    {"name": "part_key", "type": "double", "nullable": true, "metadata": {}},
                    {"name": "ts", "type": "timestamp", "nullable": true, "metadata": {}},
                    {"name": "ts_ntz", "type": "timestamp_ntz", "nullable": true, "metadata": {}},
                    {"name": "str", "type": "string", "nullable": true, "metadata": {}},
                    {"name": "dec_short", "type": "decimal(5,1)", "nullable": true, "metadata": {}},
                    {"name": "dec_long", "type": "decimal(25,3)", "nullable": true, "metadata": {}},
                    {"name": "l", "type": "long", "nullable": true, "metadata": {}},
                    {"name": "in", "type": "integer", "nullable": true, "metadata": {}},
                    {"name": "sh", "type": "short", "nullable": true, "metadata": {}},
                    {"name": "byt", "type": "byte", "nullable": true, "metadata": {}},
                    {"name": "fl", "type": "float", "nullable": true, "metadata": {}},
                    {"name": "dou", "type": "double", "nullable": true, "metadata": {}},
                    {"name": "bool", "type": "boolean", "nullable": true, "metadata": {}},
                    {"name": "bin", "type": "binary", "nullable": true, "metadata": {}},
                    {"name": "dat", "type": "date", "nullable": true, "metadata": {}},
                    {"name": "arr", "type": {"type": "array", "elementType": "integer", "containsNull": true}, "nullable": true, "metadata": {}},
                    {"name": "m", "type": {"type": "map", "keyType": "integer", "valueType": "string", "valueContainsNull": true}, "nullable": true, "metadata": {}},
                    {"name": "row", "type": {
                        "type": "struct",
                        "fields": [
                          {"name": "s1", "type": "integer", "nullable": true, "metadata": {}},
                          {"name": "s2", "type": "string", "nullable": true, "metadata": {}}
                        ]}, "nullable": true, "metadata": {}}
                  ]
                }""",
                ImmutableList.of("part_key"),
                ImmutableMap.of(
                        "configOption1", "blah",
                        "configOption2", "plah"),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(10, 20, Optional.of(ImmutableSet.of()), Optional.of(ImmutableSet.of()));
        TransactionEntry transactionEntry = new TransactionEntry("appId", 1, 1001);

        Block[] minMaxRowFieldBlocks = {
                writeNativeValue(IntegerType.INTEGER, 1L),
                writeNativeValue(createUnboundedVarcharType(), utf8Slice("a")),
        };
        Block[] nullCountRowFieldBlocks = {
                writeNativeValue(BigintType.BIGINT, 0L),
                writeNativeValue(BigintType.BIGINT, 15L),
        };
        AddFileEntry addFileEntryParquetStats = new AddFileEntry(
                "addFilePathParquet",
                ImmutableMap.of("part_key", "7.0"),
                1000,
                1001,
                true,
                Optional.empty(),
                Optional.of(new DeltaLakeParquetFileStatistics(
                        Optional.of(5L),
                        Optional.of(ImmutableMap.<String, Object>builder()
                                .put("ts", convertToTimestampWithTimeZone("2060-10-31T01:00:00.123456"))
                                .put("ts_ntz", convertToTimestamp("2060-10-31T01:00:00.123"))
                                .put("str", utf8Slice("a"))
                                .put("dec_short", 101L)
                                .put("dec_long", Int128.valueOf(111111111111123L))
                                .put("l", 1000000000L)
                                .put("in", 100000L)
                                .put("sh", 100L)
                                .put("byt", 10L)
                                .put("fl", (long) Float.floatToIntBits(0.100f))
                                .put("dou", 0.101d)
                                .put("dat", (long) parseDate(utf8Slice("2000-01-01")))
                                .put("row", new SqlRow(0, minMaxRowFieldBlocks))
                                .buildOrThrow()),
                        Optional.of(ImmutableMap.<String, Object>builder()
                                .put("ts", convertToTimestampWithTimeZone("2060-10-31T02:00:00.654321"))
                                .put("ts_ntz", convertToTimestamp("2060-10-31T02:00:00.123"))
                                .put("str", utf8Slice("a"))
                                .put("dec_short", 201L)
                                .put("dec_long", Int128.valueOf(222222222222123L))
                                .put("l", 2000000000L)
                                .put("in", 200000L)
                                .put("sh", 200L)
                                .put("byt", 20L)
                                .put("fl", (long) Float.floatToIntBits(0.200f))
                                .put("dou", 0.202d)
                                .put("dat", (long) parseDate(utf8Slice("3000-01-01")))
                                .put("row", new SqlRow(0, minMaxRowFieldBlocks))
                                .buildOrThrow()),
                        Optional.of(ImmutableMap.<String, Object>builder()
                                .put("ts", 1L)
                                .put("ts_ntz", 16L)
                                .put("str", 2L)
                                .put("dec_short", 3L)
                                .put("dec_long", 4L)
                                .put("l", 5L)
                                .put("in", 6L)
                                .put("sh", 7L)
                                .put("byt", 8L)
                                .put("fl", 9L)
                                .put("dou", 10L)
                                .put("bool", 11L)
                                .put("bin", 12L)
                                .put("dat", 13L)
                                .put("arr", 14L)
                                .put("row", new SqlRow(0, nullCountRowFieldBlocks))
                                .buildOrThrow()))),
                ImmutableMap.of(
                        "someTag", "someValue",
                        "otherTag", "otherValue"),
                Optional.empty());

        RemoveFileEntry removeFileEntry = new RemoveFileEntry(
                "removeFilePath",
                ImmutableMap.of("part_key", "7.0"),
                1000,
                true,
                Optional.empty());

        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(transactionEntry),
                ImmutableSet.of(addFileEntryParquetStats),
                ImmutableSet.of(removeFileEntry));

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");

        File targetFile = Files.createTempFile("testCheckpointWriteReadRoundtrip-", ".checkpoint.parquet").toFile();
        targetFile.deleteOnExit();

        String targetPath = "file://" + targetFile.getAbsolutePath();
        targetFile.delete(); // file must not exist when writer is called
        writer.write(entries, createOutputFile(targetPath));

        ImmutableMap<String, Type> columnTypeMapping = extractSchema(metadataEntry, protocolEntry, typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));

        CheckpointEntries readEntries = readCheckpoint(targetPath, metadataEntry, protocolEntry, true);
        assertThat(readEntries.transactionEntries()).isEqualTo(entries.transactionEntries());
        assertThat(readEntries.removeFileEntries()).isEqualTo(entries.removeFileEntries());
        assertThat(readEntries.metadataEntry()).isEqualTo(entries.metadataEntry());
        assertThat(readEntries.protocolEntry()).isEqualTo(entries.protocolEntry());
        assertThat(readEntries.addFileEntries().stream().map(x -> makeComparable(columnTypeMapping, x)).collect(toImmutableSet()))
                .isEqualTo(entries.addFileEntries().stream().map(x -> makeComparable(columnTypeMapping, x)).collect(toImmutableSet()));

        DeltaLakeFileStatistics readStatistics = getOnlyElement(readEntries.addFileEntries()).getStats().orElseThrow();
        assertThat(readStatistics.getMinValues().orElseThrow()).containsEntry("ts", convertToTimestampWithTimeZone("2060-10-31T01:00:00.123456"));
        assertThat(readStatistics.getMaxValues().orElseThrow()).containsEntry("ts", convertToTimestampWithTimeZone("2060-10-31T02:00:00.654321"));
    }

    @Test
    void testCheckpointWriteJsonReadParquet()
            throws IOException
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format(
                        "metadataFormatProvider",
                        ImmutableMap.of(
                                "formatOptionX", "blah",
                                "fomatOptionY", "plah")),
                """
                {
                  "type": "struct",
                  "fields": [
                    {"name": "part_key", "type": "double", "nullable": true, "metadata": {}},
                    {"name": "ts", "type": "timestamp", "nullable": true, "metadata": {}},
                    {"name": "ts_ntz", "type": "timestamp_ntz", "nullable": true, "metadata": {}},
                    {"name": "str", "type": "string", "nullable": true, "metadata": {}},
                    {"name": "dec_short", "type": "decimal(5,1)", "nullable": true, "metadata": {}},
                    {"name": "dec_long", "type": "decimal(25,3)", "nullable": true, "metadata": {}},
                    {"name": "l", "type": "long", "nullable": true, "metadata": {}},
                    {"name": "in", "type": "integer", "nullable": true, "metadata": {}},
                    {"name": "sh", "type": "short", "nullable": true, "metadata": {}},
                    {"name": "byt", "type": "byte", "nullable": true, "metadata": {}},
                    {"name": "fl", "type": "float", "nullable": true, "metadata": {}},
                    {"name": "dou", "type": "double", "nullable": true, "metadata": {}},
                    {"name": "bool", "type": "boolean", "nullable": true, "metadata": {}},
                    {"name": "bin", "type": "binary", "nullable": true, "metadata": {}},
                    {"name": "dat", "type": "date", "nullable": true, "metadata": {}},
                    {"name": "arr", "type": {"type": "array", "elementType": "integer", "containsNull": true}, "nullable": true, "metadata": {}},
                    {"name": "m", "type": {"type": "map", "keyType": "integer", "valueType": "string", "valueContainsNull": true}, "nullable": true, "metadata": {}},
                    {"name": "row", "type": {
                        "type": "struct",
                        "fields": [
                          {"name": "s1", "type": "integer", "nullable": true, "metadata": {}},
                          {"name": "s2", "type": "string", "nullable": true, "metadata": {}}
                        ]}, "nullable": true, "metadata": {}}
                  ]
                }""",
                ImmutableList.of("part_key"),
                ImmutableMap.of(
                        "configOption1", "blah",
                        "configOption2", "plah"),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(10, 20, Optional.empty(), Optional.empty());
        TransactionEntry transactionEntry = new TransactionEntry("appId", 1, 1001);
        AddFileEntry addFileEntryJsonStats = new AddFileEntry(
                "addFilePathJson",
                ImmutableMap.of("part_key", "7.0"),
                1000,
                1001,
                true,
                Optional.of(
                        """
                        {
                          "numRecords": 20,
                          "minValues": {
                            "ts": "2960-10-31T01:00:00.001Z",
                            "ts_ntz": "2020-01-01T01:02:03.123",
                            "str": "a",
                            "dec_short": 10.1,
                            "dec_long": 111111111111.123,
                            "l": 1000000000,
                            "in": 100000,
                            "sh": 100,
                            "byt": 10,
                            "fl": 0.100,
                            "dou": "-Infinity",
                            "dat": "2000-01-01",
                            "row": {
                              "s1": 1,
                              "s2": "a"
                            }
                          },
                          "maxValues": {
                            "ts": "2960-10-31T02:00:00.002Z",
                            "ts_ntz": "3000-01-01T01:02:03.123",
                            "str": "z",
                            "dec_short": 20.1,
                            "dec_long": 222222222222.123,
                            "l": 2000000000,
                            "in": 200000,
                            "sh": 200,
                            "byt": 20,
                            "fl": 0.200,
                            "dou": 0.202,
                            "dat": "3000-01-01",
                            "row": {
                              "s1": 2,
                              "s2": "z"
                            }
                          },
                          "nullCount": {
                            "ts": 1,
                            "str": 2,
                            "dec_short": 3,
                            "dec_long": 4,
                            "l": 5,
                            "in": 6,
                            "sh": 7,
                            "byt": 8,
                            "fl": 9,
                            "dou": 10,
                            "bool": 11,
                            "bin": 12,
                            "dat": 13,
                            "arr": 0,
                            "m": 14,
                            "row": {
                              "s1": 0,
                              "s2": 15
                            }
                          }
                        }"""),
                Optional.empty(),
                ImmutableMap.of(
                        "someTag", "someValue",
                        "otherTag", "otherValue"),
                Optional.empty());

        RemoveFileEntry removeFileEntry = new RemoveFileEntry(
                "removeFilePath",
                ImmutableMap.of("part_key", "7.0"),
                1000,
                true,
                Optional.empty());

        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(transactionEntry),
                ImmutableSet.of(addFileEntryJsonStats),
                ImmutableSet.of(removeFileEntry));

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");

        File targetFile = Files.createTempFile("testCheckpointWriteJsonReadParquet-", ".checkpoint.parquet").toFile();
        targetFile.deleteOnExit();

        String targetPath = "file://" + targetFile.getAbsolutePath();
        targetFile.delete(); // file must not exist when writer is called
        writer.write(entries, createOutputFile(targetPath));

        ImmutableMap<String, Type> columnTypeMapping = extractSchema(metadataEntry, protocolEntry, typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));

        CheckpointEntries readEntries = readCheckpoint(targetPath, metadataEntry, protocolEntry, true);
        assertThat(readEntries.transactionEntries()).isEqualTo(entries.transactionEntries());
        assertThat(readEntries.removeFileEntries()).isEqualTo(entries.removeFileEntries());
        assertThat(readEntries.metadataEntry()).isEqualTo(entries.metadataEntry());
        assertThat(readEntries.protocolEntry()).isEqualTo(entries.protocolEntry());
        assertThat(readEntries.addFileEntries().stream().map(x -> makeComparable(columnTypeMapping, x)).collect(toImmutableSet()))
                .isEqualTo(entries.addFileEntries().stream().map(x -> makeComparable(columnTypeMapping, x)).collect(toImmutableSet()));
    }

    @Test
    void testCheckpointWriteJsonReadParquetMixedCaseStructFields(@TempDir Path directory)
            throws IOException
    {
        // Schema and statistics from databricks73/insert_nested_nonlowercase_columns
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format("metadataFormatProvider", ImmutableMap.of()),
                """
                {
                  "type": "struct",
                  "fields": [
                    {"name": "an_int", "type": "integer", "nullable": true, "metadata": {}},
                    {"name": "nested", "type": {
                        "type": "struct",
                        "fields": [
                          {"name": "lower_case_string", "type": "string", "nullable": true, "metadata": {}},
                          {"name": "UPPER_CASE_STRING", "type": "string", "nullable": true, "metadata": {}},
                          {"name": "MiXeD_CaSe_StRiNg", "type": "string", "nullable": true, "metadata": {}}
                        ]}, "nullable": true, "metadata": {}}
                  ]
                }""",
                ImmutableList.of(),
                ImmutableMap.of(),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(10, 20, Optional.empty(), Optional.empty());
        AddFileEntry addFileEntry = new AddFileEntry(
                "part-00001-55d13068-dd09-43fd-ad1a-42835e2befa6-c000.snappy.parquet",
                ImmutableMap.of(),
                1391,
                1614685296000L,
                true,
                Optional.of(
                        """
                        {"numRecords":1,"minValues":{"an_int":2,"nested":{"lower_case_string":"databricks","UPPER_CASE_STRING":"DATABRICKS"}},"maxValues":{"an_int":2,"nested":{"lower_case_string":"databricks","UPPER_CASE_STRING":"DATABRICKS"}},"nullCount":{"an_int":0,"nested":{"lower_case_string":0,"UPPER_CASE_STRING":0,"MiXeD_CaSe_StRiNg":1}}}"""),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(),
                ImmutableSet.of(addFileEntry),
                ImmutableSet.of());
        Map<String, Type> columnTypeMapping = extractSchema(metadataEntry, protocolEntry, typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");
        String checkpointPath = writeCheckpoint(writer, entries, directory.resolve("mixed_case.checkpoint.parquet"));

        DeltaLakeJsonFileStatistics statistics = toJsonStatistics(columnTypeMapping, readCheckpoint(checkpointPath, metadataEntry, protocolEntry, true));
        Map<String, Object> nestedMinMax = ImmutableMap.of("lower_case_string", "databricks", "upper_case_string", "DATABRICKS");
        assertThat(statistics.getMinValues()).contains(ImmutableMap.of("an_int", 2L, "nested", nestedMinMax));
        assertThat(statistics.getMaxValues()).contains(ImmutableMap.of("an_int", 2L, "nested", nestedMinMax));
        assertThat(statistics.getNullCount()).contains(ImmutableMap.of(
                "an_int", 0L,
                "nested", ImmutableMap.of("lower_case_string", 0L, "upper_case_string", 0L, "mixed_case_string", 1L)));
    }

    @Test
    void testCheckpointWriteReadMissingStructNullCounts(@TempDir Path directory)
            throws IOException
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format("metadataFormatProvider", ImmutableMap.of()),
                """
                {
                  "type": "struct",
                  "fields": [
                    {"name": "id", "type": "integer", "nullable": true, "metadata": {}},
                    {"name": "row", "type": {
                        "type": "struct",
                        "fields": [
                          {"name": "s1", "type": "integer", "nullable": true, "metadata": {}},
                          {"name": "s2", "type": "string", "nullable": true, "metadata": {}},
                          {"name": "s3", "type": {
                              "type": "struct",
                              "fields": [
                                {"name": "x", "type": "integer", "nullable": true, "metadata": {}}
                              ]}, "nullable": true, "metadata": {}}
                        ]}, "nullable": true, "metadata": {}}
                  ]
                }""",
                ImmutableList.of(),
                ImmutableMap.of(),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(10, 20, Optional.empty(), Optional.empty());
        // The file was written before s2 and s3 were added to the struct, so it has no statistics for them
        AddFileEntry addFileEntry = new AddFileEntry(
                "addFilePath",
                ImmutableMap.of(),
                1000,
                1001,
                true,
                Optional.of(
                        """
                        {"numRecords":20,"minValues":{"id":1,"row":{"s1":1}},"maxValues":{"id":2,"row":{"s1":2}},"nullCount":{"id":0,"row":{"s1":3}}}"""),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(),
                ImmutableSet.of(addFileEntry),
                ImmutableSet.of());
        Map<String, Type> columnTypeMapping = extractSchema(metadataEntry, protocolEntry, typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));
        Map<String, Object> expectedMinValues = ImmutableMap.of("id", 1L, "row", ImmutableMap.of("s1", 1L));
        Map<String, Object> expectedMaxValues = ImmutableMap.of("id", 2L, "row", ImmutableMap.of("s1", 2L));
        Map<String, Object> expectedNullCount = ImmutableMap.of("id", 0L, "row", ImmutableMap.of("s1", 3L));

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");
        String firstCheckpointPath = writeCheckpoint(writer, entries, directory.resolve("first.checkpoint.parquet"));

        CheckpointEntries firstEntries = readCheckpoint(firstCheckpointPath, metadataEntry, protocolEntry, true);
        // The next checkpoint is written from the statistics read from the first one
        String secondCheckpointPath = writeCheckpoint(writer, firstEntries, directory.resolve("second.checkpoint.parquet"));

        DeltaLakeJsonFileStatistics firstStatistics = toJsonStatistics(columnTypeMapping, firstEntries);
        assertThat(firstStatistics.getMinValues()).contains(expectedMinValues);
        assertThat(firstStatistics.getMaxValues()).contains(expectedMaxValues);
        assertThat(firstStatistics.getNullCount()).contains(expectedNullCount);

        DeltaLakeJsonFileStatistics secondStatistics = toJsonStatistics(columnTypeMapping, readCheckpoint(secondCheckpointPath, metadataEntry, protocolEntry, true));
        assertThat(secondStatistics.getMinValues()).contains(expectedMinValues);
        assertThat(secondStatistics.getMaxValues()).contains(expectedMaxValues);
        assertThat(secondStatistics.getNullCount()).contains(expectedNullCount);
    }

    @Test
    void testCheckpointTightBounds(@TempDir Path directory)
            throws IOException
    {
        MetadataEntry metadataEntry = MetadataEntry.builder()
                .setSchemaString("{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}")
                .setConfiguration(ImmutableMap.of("delta.enableDeletionVectors", "true"))
                .build();
        ProtocolEntry protocolEntry = new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of(DELETION_VECTORS_FEATURE_NAME)), Optional.of(ImmutableSet.of(DELETION_VECTORS_FEATURE_NAME)));
        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(),
                ImmutableSet.of(
                        fileWithTightBounds("wide.parquet", Optional.of(false)),
                        fileWithTightBounds("tight.parquet", Optional.of(true)),
                        fileWithTightBounds("unknown.parquet", Optional.empty())),
                ImmutableSet.of());

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");
        String checkpointPath = directory.resolve("bounds.checkpoint.parquet").toUri().toString();
        writer.write(entries, createOutputFile(checkpointPath));
        Map<String, Optional<Boolean>> expectedTightBounds = ImmutableMap.of(
                "wide.parquet", Optional.of(false),
                "tight.parquet", Optional.of(true),
                "unknown.parquet", Optional.empty());
        assertThat(tightBoundsByPath(readCheckpoint(checkpointPath, metadataEntry, protocolEntry, true))).isEqualTo(expectedTightBounds);

        MetadataEntry parsedOnlyMetadata = MetadataEntry.builder(metadataEntry)
                .setConfiguration(ImmutableMap.of("delta.enableDeletionVectors", "true", "delta.checkpoint.writeStatsAsJson", "false"))
                .build();
        CheckpointEntries parsedOnlyEntries = new CheckpointEntries(
                parsedOnlyMetadata,
                protocolEntry,
                entries.transactionEntries(),
                entries.addFileEntries(),
                entries.removeFileEntries());
        String parsedOnlyPath = directory.resolve("parsed.checkpoint.parquet").toUri().toString();
        writer.write(parsedOnlyEntries, createOutputFile(parsedOnlyPath));
        assertThat(tightBoundsByPath(readCheckpoint(parsedOnlyPath, parsedOnlyMetadata, protocolEntry, true))).isEqualTo(expectedTightBounds);
    }

    @Test
    void testStreamingWriterCountsEntries(@TempDir Path directory)
            throws IOException
    {
        MetadataEntry metadataEntry = MetadataEntry.builder()
                .setSchemaString("{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}")
                .setConfiguration(ImmutableMap.of())
                .build();
        ProtocolEntry protocolEntry = new ProtocolEntry(1, 2, Optional.empty(), Optional.empty());
        TransactionEntry transactionEntry = new TransactionEntry("appId", 1, 1001);
        AddFileEntry firstAdd = fileWithTightBounds("first.parquet", Optional.empty());
        AddFileEntry secondAdd = fileWithTightBounds("second.parquet", Optional.empty());
        RemoveFileEntry removeFileEntry = new RemoveFileEntry("removed.parquet", ImmutableMap.of(), 1000, true, Optional.empty());

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");
        String checkpointPath = directory.resolve("streamed.checkpoint.parquet").toUri().toString();
        try (CheckpointWriter.CheckpointFileWriter checkpointFileWriter = writer.createWriter(metadataEntry, protocolEntry, Optional.empty(), createOutputFile(checkpointPath))) {
            assertThat(checkpointFileWriter.getEntryCount()).isEqualTo(2);
            checkpointFileWriter.writeTransaction(transactionEntry);
            checkpointFileWriter.writeAddFile(firstAdd);
            checkpointFileWriter.writeRemoveFile(removeFileEntry);
            checkpointFileWriter.writeAddFile(secondAdd);
            checkpointFileWriter.finish();
            assertThat(checkpointFileWriter.getEntryCount()).isEqualTo(6);
        }

        CheckpointEntries readEntries = readCheckpoint(checkpointPath, metadataEntry, protocolEntry, true);
        assertThat(readEntries.metadataEntry()).isEqualTo(metadataEntry);
        assertThat(readEntries.protocolEntry()).isEqualTo(protocolEntry);
        assertThat(readEntries.transactionEntries()).containsExactly(transactionEntry);
        assertThat(readEntries.addFileEntries().stream().map(AddFileEntry::getPath)).containsExactlyInAnyOrder("first.parquet", "second.parquet");
        assertThat(readEntries.removeFileEntries()).containsExactly(removeFileEntry);
    }

    private static Map<String, Optional<Boolean>> tightBoundsByPath(CheckpointEntries entries)
    {
        return entries.addFileEntries().stream()
                .collect(toImmutableMap(AddFileEntry::getPath, entry -> {
                    DeltaLakeFileStatistics statistics = entry.getStats().orElseThrow();
                    assertThat(statistics).isInstanceOf(DeltaLakeParquetFileStatistics.class);
                    assertThat(statistics.getNumRecords()).contains(5L);
                    return statistics.getTightBounds();
                }));
    }

    private static AddFileEntry fileWithTightBounds(String path, Optional<Boolean> tightBounds)
    {
        return new AddFileEntry(
                path,
                ImmutableMap.of(),
                100,
                1000,
                false,
                Optional.empty(),
                Optional.of(new DeltaLakeParquetFileStatistics(
                        Optional.of(5L),
                        Optional.of(ImmutableMap.of("x", 1L)),
                        Optional.of(ImmutableMap.of("x", 5L)),
                        Optional.of(ImmutableMap.of("x", 0L)),
                        tightBounds)),
                ImmutableMap.of(),
                Optional.of(new DeletionVectorEntry("i", "encoded", OptionalInt.empty(), 1, 1)));
    }

    private static long convertToTimestamp(String value)
    {
        LocalDateTime localDateTime = LocalDateTime.parse(value);
        return localDateTime.toEpochSecond(UTC) * MICROSECONDS_PER_SECOND
                + localDateTime.getNano() / NANOSECONDS_PER_MICROSECOND;
    }

    private static LongTimestampWithTimeZone convertToTimestampWithTimeZone(String value)
    {
        LocalDateTime localDateTime = LocalDateTime.parse(value);
        return LongTimestampWithTimeZone.fromEpochSecondsAndFraction(localDateTime.toEpochSecond(UTC), (long) localDateTime.getNano() * PICOSECONDS_PER_NANOSECOND, UTC_KEY);
    }

    @Test
    public void testJsonStatsTimestampMaximumRoundsUpInCheckpointStruct(@TempDir Path directory)
            throws IOException
    {
        DeltaLakeParquetFileStatistics statistics = roundTripJsonStatistics(directory, "{" +
                "\"numRecords\":1," +
                "\"minValues\":{\"ts\":\"2024-01-15T10:30:00.123456Z\"}," +
                "\"maxValues\":{\"ts\":\"2024-01-15T10:30:00.123456Z\"}," +
                "\"nullCount\":{\"ts\":0}}");

        assertThat(statistics.getMinValues()).contains(ImmutableMap.of("ts", LongTimestampWithTimeZone.fromEpochMillisAndFraction(1705314600123L, 456_000_000, UTC_KEY)));
        assertThat(statistics.getMaxValues()).contains(ImmutableMap.of("ts", LongTimestampWithTimeZone.fromEpochMillisAndFraction(1705314600124L, 0, UTC_KEY)));
    }

    @Test
    public void testJsonStatsTimestampOnMillisecondBoundaryIsUnchangedInCheckpointStruct(@TempDir Path directory)
            throws IOException
    {
        DeltaLakeParquetFileStatistics statistics = roundTripJsonStatistics(directory, "{" +
                "\"numRecords\":1," +
                "\"minValues\":{\"ts\":\"2024-01-15T10:30:00.123Z\"}," +
                "\"maxValues\":{\"ts\":\"2024-01-15T10:30:00.123Z\"}," +
                "\"nullCount\":{\"ts\":0}}");

        assertThat(statistics.getMinValues()).contains(ImmutableMap.of("ts", LongTimestampWithTimeZone.fromEpochMillisAndFraction(1705314600123L, 0, UTC_KEY)));
        assertThat(statistics.getMaxValues()).contains(ImmutableMap.of("ts", LongTimestampWithTimeZone.fromEpochMillisAndFraction(1705314600123L, 0, UTC_KEY)));
    }

    private DeltaLakeParquetFileStatistics roundTripJsonStatistics(Path directory, String jsonStatistics)
            throws IOException
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format("metadataFormatProvider", ImmutableMap.of()),
                "{\"type\":\"struct\",\"fields\":[{\"name\":\"ts\",\"type\":\"timestamp\",\"nullable\":true,\"metadata\":{}}]}",
                ImmutableList.of(),
                ImmutableMap.of(
                        "delta.checkpoint.writeStatsAsStruct", "true",
                        "delta.checkpoint.writeStatsAsJson", "false"),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(10, 20, Optional.of(ImmutableSet.of()), Optional.of(ImmutableSet.of()));
        AddFileEntry addFileEntry = new AddFileEntry(
                "addFilePath",
                ImmutableMap.of(),
                1000,
                1001,
                true,
                Optional.of(jsonStatistics),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        CheckpointEntries entries = new CheckpointEntries(metadataEntry, protocolEntry, ImmutableSet.of(), ImmutableSet.of(addFileEntry), ImmutableSet.of());

        String targetPath = directory.resolve("checkpoint.parquet").toUri().toString();
        new CheckpointWriter(typeManager, checkpointSchemaManager, "test").write(entries, createOutputFile(targetPath));

        CheckpointEntries readEntries = readCheckpoint(targetPath, metadataEntry, protocolEntry, true);
        return (DeltaLakeParquetFileStatistics) getOnlyElement(readEntries.addFileEntries()).getStats().orElseThrow();
    }

    @Test
    public void testDisablingRowStatistics()
            throws IOException
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format(
                        "metadataFormatProvider",
                        ImmutableMap.of(
                                "formatOptionX", "blah",
                                "fomatOptionY", "plah")),
                """
                {
                  "type":"struct",
                  "fields":[
                    {"name":"part_key","type":"double","nullable":true,"metadata":{}},
                    {"name":"row","type":{"type":"struct","fields":[{"name":"s1","type":"integer","nullable":true,"metadata":{}},{"name":"s2","type":"string","nullable":true,"metadata":{}}]},"nullable":true,"metadata":{}}
                  ]
                }""",
                ImmutableList.of("part_key"),
                ImmutableMap.of(),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(10, 20, Optional.of(ImmutableSet.of()), Optional.of(ImmutableSet.of()));
        Block[] minMaxRowFieldBlocks = {
                writeNativeValue(IntegerType.INTEGER, 1L),
                writeNativeValue(createUnboundedVarcharType(), utf8Slice("a")),
        };
        Block[] nullCountRowFieldBlocks = {
                writeNativeValue(BigintType.BIGINT, 0L),
                writeNativeValue(BigintType.BIGINT, 15L),
        };
        AddFileEntry addFileEntryParquetStats = new AddFileEntry(
                "addFilePathParquet",
                ImmutableMap.of("part_key", "7.0"),
                1000,
                1001,
                true,
                Optional.empty(),
                Optional.of(new DeltaLakeParquetFileStatistics(
                        Optional.of(5L),
                        Optional.of(ImmutableMap.of("row", new SqlRow(0, minMaxRowFieldBlocks))),
                        Optional.of(ImmutableMap.of("row", new SqlRow(0, minMaxRowFieldBlocks))),
                        Optional.of(ImmutableMap.of("row", new SqlRow(0, nullCountRowFieldBlocks))))),
                ImmutableMap.of(),
                Optional.empty());

        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(),
                ImmutableSet.of(addFileEntryParquetStats),
                ImmutableSet.of());

        CheckpointWriter writer = new CheckpointWriter(typeManager, checkpointSchemaManager, "test");

        File targetFile = Files.createTempFile("testCheckpointWriteReadRoundtrip-", ".checkpoint.parquet").toFile();
        targetFile.deleteOnExit();

        String targetPath = "file://" + targetFile.getAbsolutePath();
        targetFile.delete(); // file must not exist when writer is called
        writer.write(entries, createOutputFile(targetPath));

        CheckpointEntries readEntries = readCheckpoint(targetPath, metadataEntry, protocolEntry, false);
        AddFileEntry addFileEntry = getOnlyElement(readEntries.addFileEntries());
        assertThat(addFileEntry.getStats()).isPresent();

        DeltaLakeParquetFileStatistics fileStatistics = (DeltaLakeParquetFileStatistics) addFileEntry.getStats().get();
        assertThat(fileStatistics.getMinValues().get()).isEmpty();
        assertThat(fileStatistics.getMaxValues().get()).isEmpty();
        assertThat(fileStatistics.getNullCount().get()).isEmpty();
    }

    private void assertDeletionVectorRoundtrip(boolean restoreWithoutDeletionVector, Map<String, String> configuration)
            throws IOException
    {
        MetadataEntry metadata = new MetadataEntry(
                "metadataId",
                "",
                "",
                new MetadataEntry.Format("parquet", ImmutableMap.of()),
                "{\"type\":\"struct\",\"fields\":[{\"name\":\"value\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}",
                ImmutableList.of(),
                configuration,
                1);
        ProtocolEntry protocol = new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of("deletionVectors")), Optional.of(ImmutableSet.of("deletionVectors")));
        CheckpointBuilder builder = new CheckpointBuilder();
        builder.addLogEntry(metadataEntry(metadata));
        builder.addLogEntry(protocolEntry(protocol));
        AddFileEntry original = new AddFileEntry("a", ImmutableMap.of(), 1, 1, true, Optional.empty(), Optional.empty(), ImmutableMap.of(), Optional.empty());
        builder.addLogEntry(addFileEntry(original));

        Optional<DeletionVectorEntry> previousDeletionVector = Optional.empty();
        for (DeletionVectorEntry deletionVector : ImmutableList.of(
                new DeletionVectorEntry("i", "inline", OptionalInt.empty(), 34, 1),
                new DeletionVectorEntry("p", "file:///deletion_vector.bin", OptionalInt.of(1), 36, 2),
                new DeletionVectorEntry("p", "file:///deletion_vector.bin", OptionalInt.of(39), 38, 3))) {
            builder.addLogEntry(removeFileEntry(new RemoveFileEntry("a", ImmutableMap.of(), 1, true, previousDeletionVector)));
            builder.addLogEntry(addFileEntry(new AddFileEntry("a", ImmutableMap.of(), 1, 1, true, Optional.empty(), Optional.empty(), ImmutableMap.of(), Optional.of(deletionVector))));
            previousDeletionVector = Optional.of(deletionVector);
        }
        if (restoreWithoutDeletionVector) {
            builder.addLogEntry(removeFileEntry(new RemoveFileEntry("a", ImmutableMap.of(), 2, true, previousDeletionVector)));
            builder.addLogEntry(addFileEntry(original));
        }

        CheckpointEntries expected = builder.build();
        CheckpointEntries entries = expected;
        for (int checkpoint = 0; checkpoint < 2; checkpoint++) {
            File targetFile = Files.createTempFile("testDeletionVectorRoundtrip-", ".checkpoint.parquet").toFile();
            targetFile.deleteOnExit();
            String targetPath = targetFile.toURI().toString();
            targetFile.delete();
            new CheckpointWriter(typeManager, checkpointSchemaManager, "test").write(entries, createOutputFile(targetPath));

            entries = readCheckpoint(targetPath, metadata, protocol, true);
            assertThat(entries.addFileEntries()).containsExactlyElementsOf(expected.addFileEntries());
            assertEqualsIgnoreOrder(entries.removeFileEntries(), expected.removeFileEntries());
        }
    }

    @Test
    public void testSidecarWriteReadRoundtrip()
            throws IOException
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format("parquet", ImmutableMap.of()),
                """
                {
                  "type": "struct",
                  "fields": [
                    {"name": "part_key", "type": "integer", "nullable": true, "metadata": {}},
                    {"name": "l", "type": "long", "nullable": true, "metadata": {}},
                    {"name": "str", "type": "string", "nullable": true, "metadata": {}}
                  ]
                }""",
                ImmutableList.of("part_key"),
                ImmutableMap.of("delta.checkpointPolicy", "v2"),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of("v2Checkpoint")), Optional.of(ImmutableSet.of("v2Checkpoint")));
        AddFileEntry addFileEntry = new AddFileEntry(
                "part_key=7/addFilePath",
                ImmutableMap.of("part_key", "7"),
                1000,
                1001,
                true,
                Optional.of(
                        """
                        {"numRecords":20,"minValues":{"l":1,"str":"a"},"maxValues":{"l":10,"str":"z"},"nullCount":{"l":0,"str":2}}"""),
                Optional.empty(),
                ImmutableMap.of("someTag", "someValue"),
                Optional.empty());
        RemoveFileEntry removeFileEntry = new RemoveFileEntry(
                "part_key=7/removeFilePath",
                ImmutableMap.of("part_key", "7"),
                1000,
                true,
                Optional.empty());
        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(new TransactionEntry("appId", 1, 1001)),
                ImmutableSet.of(addFileEntry),
                ImmutableSet.of(removeFileEntry));

        File targetFile = Files.createTempFile("testSidecarWriteReadRoundtrip-", ".parquet").toFile();
        targetFile.deleteOnExit();
        String targetPath = "file://" + targetFile.getAbsolutePath();
        targetFile.delete(); // file must not exist when writer is called
        new CheckpointWriter(typeManager, checkpointSchemaManager, "test").writeSidecar(entries, Optional.empty(), createOutputFile(targetPath));

        TrinoFileSystem fileSystem = new HdfsFileSystemFactory(HDFS_ENVIRONMENT, HDFS_FILE_SYSTEM_STATS).create(SESSION);
        TrinoInputFile sidecarFile = fileSystem.newInputFile(Location.of(targetPath));
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(
                new TrinoParquetDataSource(sidecarFile, ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats()),
                Optional.empty());
        assertThat(parquetMetadata.getFileMetaData().getSchema().getFields())
                .extracting(org.apache.parquet.schema.Type::getName)
                .containsExactly("add", "remove");

        // Read the sidecar the way TableSnapshot reads V2 checkpoint sidecars
        CheckpointEntryIterator iterator = new CheckpointEntryIterator(
                sidecarFile,
                SESSION,
                sidecarFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(ADD, REMOVE),
                Optional.of(metadataEntry),
                Optional.of(protocolEntry),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.of(alwaysTrue()));
        ImmutableList.Builder<AddFileEntry> readAddEntries = ImmutableList.builder();
        ImmutableList.Builder<RemoveFileEntry> readRemoveEntries = ImmutableList.builder();
        try {
            while (iterator.hasNext()) {
                DeltaLakeTransactionLogEntry entry = iterator.next();
                assertThat(entry.getMetaData()).isNull();
                assertThat(entry.getProtocol()).isNull();
                assertThat(entry.getTxn()).isNull();
                if (entry.getAdd() != null) {
                    readAddEntries.add(entry.getAdd());
                }
                if (entry.getRemove() != null) {
                    readRemoveEntries.add(entry.getRemove());
                }
            }
        }
        finally {
            iterator.close();
        }

        assertThat(readRemoveEntries.build()).containsExactly(removeFileEntry);
        AddFileEntry readAddEntry = getOnlyElement(readAddEntries.build());
        assertThat(readAddEntry.getPath()).isEqualTo(addFileEntry.getPath());
        assertThat(readAddEntry.getPartitionValues()).isEqualTo(addFileEntry.getPartitionValues());
        assertThat(readAddEntry.getSize()).isEqualTo(addFileEntry.getSize());
        assertThat(readAddEntry.getModificationTime()).isEqualTo(addFileEntry.getModificationTime());
        assertThat(readAddEntry.getTags()).isEqualTo(addFileEntry.getTags());
        assertThat(readAddEntry.getStats().orElseThrow().getNumRecords()).hasValue(20L);
    }

    private AddFileEntry makeComparable(Map<String, Type> columnTypeMapping, AddFileEntry original)
    {
        return new AddFileEntry(
                original.getPath(),
                original.getPartitionValues(),
                original.getSize(),
                original.getModificationTime(),
                original.isDataChange(),
                original.getStatsString(),
                makeComparable(columnTypeMapping, original.getStats()),
                original.getTags(),
                original.getDeletionVector());
    }

    private Optional<DeltaLakeParquetFileStatistics> makeComparable(Map<String, Type> columnTypeMapping, Optional<? extends DeltaLakeFileStatistics> original)
    {
        if (original.isEmpty()) {
            return Optional.empty();
        }

        DeltaLakeJsonFileStatistics stats;
        if (original.get() instanceof DeltaLakeJsonFileStatistics jsonStats) {
            stats = jsonStats;
        }
        else if (original.get() instanceof DeltaLakeParquetFileStatistics parquetStats) {
            stats = convertParquetToJsonStatistics(columnTypeMapping, parquetStats);
        }
        else {
            throw new RuntimeException("Unsupported subclass of DeltaLakeFileStatistics");
        }

        return Optional.of(
                new DeltaLakeParquetFileStatistics(
                        stats.getNumRecords(),
                        makeComparableStatistics(columnTypeMapping, stats.getMinValues()),
                        makeComparableStatistics(columnTypeMapping, stats.getMaxValues()),
                        makeComparableStatistics(columnTypeMapping, stats.getNullCount()),
                        stats.getTightBounds()));
    }

    private Optional<Map<String, Object>> makeComparableStatistics(Map<String, Type> columnTypeMapping, Optional<Map<String, Object>> original)
    {
        if (original.isEmpty()) {
            return Optional.empty();
        }

        Map<String, Object> stats = original.get();
        ImmutableMap.Builder<String, Object> comparableStats = ImmutableMap.builder();
        for (String key : stats.keySet()) {
            Object statsValue = stats.get(key);
            Type type = columnTypeMapping.get(key);
            if (statsValue instanceof SqlRow sqlRow) {
                // todo: this validation is just broken. The only way to compare values is to use types.
                // see https://github.com/trinodb/trino/issues/19557
                List<String> logicalSizes = sqlRow.getRawFieldBlocks().stream()
                        .map(block -> block.getUnderlyingValueBlock().getClass().getName())
                        .collect(toImmutableList());
                comparableStats.put(key, logicalSizes);
            }
            else if (statsValue instanceof Slice slice) {
                comparableStats.put(key, slice.toStringUtf8());
            }
            else if (type instanceof TimestampType && statsValue instanceof String stringValue) {
                // Coerce ntz timestamps to tz as we support reading both
                if (!stringValue.endsWith("Z")) {
                    stringValue += "Z";
                }
                comparableStats.put(key, stringValue);
            }
            else if (type instanceof DecimalType decimalType && statsValue instanceof Double doubleValue) {
                // Convert Decimals to a String representation for comparison
                comparableStats.put(key, BigDecimal.valueOf(doubleValue)
                        .setScale(decimalType.getScale(), HALF_UP)
                        .toPlainString());
            }
            else {
                comparableStats.put(key, statsValue.toString());
            }
        }

        return Optional.of(comparableStats.buildOrThrow());
    }

    private CheckpointEntries readCheckpoint(String checkpointPath, MetadataEntry metadataEntry, ProtocolEntry protocolEntry, boolean rowStatisticsEnabled)
            throws IOException
    {
        TrinoFileSystem fileSystem = new HdfsFileSystemFactory(HDFS_ENVIRONMENT, HDFS_FILE_SYSTEM_STATS).create(SESSION);
        TrinoInputFile checkpointFile = fileSystem.newInputFile(Location.of(checkpointPath));

        Iterator<DeltaLakeTransactionLogEntry> checkpointEntryIterator = new CheckpointEntryIterator(
                checkpointFile,
                SESSION,
                checkpointFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(METADATA, PROTOCOL, TRANSACTION, ADD, REMOVE),
                Optional.of(metadataEntry),
                Optional.of(protocolEntry),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                rowStatisticsEnabled,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.of(alwaysTrue()));

        CheckpointBuilder checkpointBuilder = new CheckpointBuilder();
        while (checkpointEntryIterator.hasNext()) {
            DeltaLakeTransactionLogEntry entry = checkpointEntryIterator.next();
            checkpointBuilder.addLogEntry(entry);
        }

        return checkpointBuilder.build();
    }

    private static TrinoOutputFile createOutputFile(String path)
    {
        return new HdfsFileSystemFactory(HDFS_ENVIRONMENT, HDFS_FILE_SYSTEM_STATS).create(SESSION).newOutputFile(Location.of(path));
    }

    private static String writeCheckpoint(CheckpointWriter writer, CheckpointEntries entries, Path path)
            throws IOException
    {
        String checkpointPath = path.toUri().toString();
        writer.write(entries, createOutputFile(checkpointPath));
        return checkpointPath;
    }

    private static DeltaLakeJsonFileStatistics toJsonStatistics(Map<String, Type> columnTypeMapping, CheckpointEntries entries)
    {
        DeltaLakeParquetFileStatistics statistics = (DeltaLakeParquetFileStatistics) getOnlyElement(entries.addFileEntries()).getStats().orElseThrow();
        return convertParquetToJsonStatistics(columnTypeMapping, statistics);
    }

    @Test
    public void testSplitFileActions()
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format("metadataFormatProvider", ImmutableMap.of()),
                "{\"type\":\"struct\",\"fields\":[]}",
                ImmutableList.of(),
                ImmutableMap.of(),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of("v2Checkpoint")), Optional.of(ImmutableSet.of("v2Checkpoint")));
        Set<AddFileEntry> addFileEntries = IntStream.range(0, 5)
                .mapToObj(i -> new AddFileEntry("add" + i, ImmutableMap.of(), 1, 1, true, Optional.empty(), Optional.empty(), ImmutableMap.of(), Optional.empty()))
                .collect(toImmutableSet());
        Set<RemoveFileEntry> removeFileEntries = IntStream.range(0, 3)
                .mapToObj(i -> new RemoveFileEntry("remove" + i, ImmutableMap.of(), 1, true, Optional.empty()))
                .collect(toImmutableSet());
        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(new TransactionEntry("app", 1, 1)),
                addFileEntries,
                removeFileEntries);

        List<CheckpointEntries> parts = CheckpointWriterManager.splitFileActions(entries, 3);
        assertThat(parts).extracting(part -> part.addFileEntries().size() + part.removeFileEntries().size()).containsExactly(3, 3, 2);
        assertEqualsIgnoreOrder(parts.stream().flatMap(part -> part.addFileEntries().stream()).collect(toImmutableList()), addFileEntries);
        assertEqualsIgnoreOrder(parts.stream().flatMap(part -> part.removeFileEntries().stream()).collect(toImmutableList()), removeFileEntries);
        assertThat(parts).allSatisfy(part -> {
            assertThat(part.transactionEntries()).isEmpty();
            assertThat(part.metadataEntry()).isEqualTo(metadataEntry);
            assertThat(part.protocolEntry()).isEqualTo(protocolEntry);
        });

        assertThat(CheckpointWriterManager.splitFileActions(entries, 100)).hasSize(1);
        assertThat(CheckpointWriterManager.splitFileActions(entries, 1)).hasSize(8);
        assertThat(CheckpointWriterManager.splitFileActions(
                new CheckpointEntries(metadataEntry, protocolEntry, ImmutableSet.of(), ImmutableSet.of(), ImmutableSet.of()), 3)).isEmpty();
    }

    @Test
    public void testSortForRangeSidecars()
    {
        MetadataEntry metadataEntry = new MetadataEntry(
                "metadataId",
                "metadataName",
                "metadataDescription",
                new MetadataEntry.Format("metadataFormatProvider", ImmutableMap.of()),
                """
                {"type":"struct","fields":[
                  {"name":"id","type":"long","nullable":true,"metadata":{}},
                  {"name":"n","type":"integer","nullable":true,"metadata":{}},
                  {"name":"f","type":"float","nullable":true,"metadata":{}}]}
                """,
                ImmutableList.of("n", "f"),
                ImmutableMap.of(),
                1000);
        ProtocolEntry protocolEntry = new ProtocolEntry(3, 7, Optional.of(ImmutableSet.of("v2Checkpoint")), Optional.of(ImmutableSet.of("v2Checkpoint")));
        // Typed order differs from the string order of the partition values ("10" < "2", "-0.5" < "-3.0") and from the path order
        Set<AddFileEntry> addFileEntries = ImmutableSet.of(
                rangeSidecarsAddEntry("p1", ImmutableMap.of("n", "10", "f", "1.5")),
                rangeSidecarsAddEntry("p2", ImmutableMap.of("n", "2", "f", "-0.5")),
                rangeSidecarsAddEntry("p3", ImmutableMap.of("n", "2", "f", "-3.0")),
                rangeSidecarsAddEntry("p4", ImmutableMap.of("f", "1")),
                rangeSidecarsAddEntry("p0", ImmutableMap.of("n", "10", "f", "1.5")),
                rangeSidecarsAddEntry("p5", ImmutableMap.of("n", "", "f", "0")));
        Set<RemoveFileEntry> removeFileEntries = ImmutableSet.of(
                new RemoveFileEntry("r2", ImmutableMap.of("n", "1"), 1, true, Optional.empty()),
                new RemoveFileEntry("r1", ImmutableMap.of("n", "3"), 1, true, Optional.empty()));
        CheckpointEntries entries = new CheckpointEntries(
                metadataEntry,
                protocolEntry,
                ImmutableSet.of(new TransactionEntry("app", 1, 1)),
                addFileEntries,
                removeFileEntries);

        CheckpointEntries sorted = CheckpointWriterManager.sortForRangeSidecars(
                entries,
                extractPartitionColumns(metadataEntry, protocolEntry, TESTING_TYPE_MANAGER),
                TESTING_TYPE_MANAGER.getTypeOperators());
        // Null partition values first, then by n, f and path
        assertThat(sorted.addFileEntries()).extracting(AddFileEntry::getPath).containsExactly("p5", "p4", "p3", "p2", "p0", "p1");
        assertThat(sorted.removeFileEntries()).extracting(RemoveFileEntry::path).containsExactly("r1", "r2");
        assertThat(sorted.transactionEntries()).isEqualTo(entries.transactionEntries());
        assertThat(sorted.metadataEntry()).isEqualTo(metadataEntry);

        // Adds fill the first sidecars, removes the last ones
        assertThat(CheckpointWriterManager.splitFileActions(sorted, 3))
                .extracting(part -> part.addFileEntries().stream().map(AddFileEntry::getPath).toList(), part -> part.removeFileEntries().stream().map(RemoveFileEntry::path).toList())
                .containsExactly(
                        tuple(List.of("p5", "p4", "p3"), List.of()),
                        tuple(List.of("p2", "p0", "p1"), List.of()),
                        tuple(List.of(), List.of("r1", "r2")));
    }

    private static AddFileEntry rangeSidecarsAddEntry(String path, Map<String, String> partitionValues)
    {
        return new AddFileEntry(path, partitionValues, 1, 1, true, Optional.empty(), Optional.empty(), ImmutableMap.of(), Optional.empty());
    }
}
