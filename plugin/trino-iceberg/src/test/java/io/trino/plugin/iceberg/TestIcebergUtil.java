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
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.plugin.iceberg.IcebergUtil.SnapshotManifests;
import io.trino.spi.connector.ColumnMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.manifestFile;
import static io.trino.plugin.iceberg.IcebergUtil.getColumnMetadatas;
import static io.trino.plugin.iceberg.IcebergUtil.getLatestMetadataLocation;
import static io.trino.plugin.iceberg.IcebergUtil.getParquetDictionaryDisabledColumnNames;
import static io.trino.plugin.iceberg.IcebergUtil.getProjectedColumns;
import static io.trino.plugin.iceberg.IcebergUtil.hasFewManifests;
import static io.trino.plugin.iceberg.IcebergUtil.parseVersion;
import static io.trino.plugin.iceberg.IcebergUtil.resolveParquetDictionaryDisabledColumns;
import static io.trino.plugin.iceberg.IcebergUtil.schemaFromHandles;
import static io.trino.plugin.iceberg.util.IcebergParquetSchemaConverter.convert;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Collections.nCopies;
import static org.apache.iceberg.ManifestFile.ADDED_FILES_COUNT;
import static org.apache.iceberg.ManifestFile.DELETED_FILES_COUNT;
import static org.apache.iceberg.ManifestFile.EXISTING_FILES_COUNT;
import static org.apache.iceberg.TableProperties.PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

public class TestIcebergUtil
{
    @Test
    public void testParseVersion()
    {
        assertThat(parseVersion("00000-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json")).isEqualTo(0);
        assertThat(parseVersion("99999-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json")).isEqualTo(99999);
        assertThat(parseVersion("00010-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json")).isEqualTo(10);
        assertThat(parseVersion("00011-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json")).isEqualTo(11);
        assertThat(parseVersion("v0.metadata.json")).isEqualTo(0);
        assertThat(parseVersion("v10.metadata.json")).isEqualTo(10);
        assertThat(parseVersion("v99999.metadata.json")).isEqualTo(99999);
        assertThat(parseVersion("v0.gz.metadata.json")).isEqualTo(0);
        assertThat(parseVersion("v0.metadata.json.gz")).isEqualTo(0);

        assertThatThrownBy(() -> parseVersion("hdfs://hadoop-master:9000/user/hive/warehouse/orders_5-581fad8517934af6be1857a903559d44/metadata/00000-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json"))
                .hasMessageMatching("Not a file name: .*");
        assertThatThrownBy(() -> parseVersion("orders_5_581fad8517934af6be1857a903559d44"))
                .hasMessageMatching("Invalid metadata file name: .*");
        assertThatThrownBy(() -> parseVersion("metadata"))
                .hasMessageMatching("Invalid metadata file name:.*");
        assertThatThrownBy(() -> parseVersion("00010_409702ba_4735_4645_8f14_09537cc0b2c8.metadata.json"))
                .hasMessageMatching("Invalid metadata file name:.*");
        assertThatThrownBy(() -> parseVersion("v10_metadata_json"))
                .hasMessageMatching("Invalid metadata file name:.*");
        assertThatThrownBy(() -> parseVersion("v1..gz.metadata.json"))
                .hasMessageMatching("Invalid metadata file name:.*");
        assertThatThrownBy(() -> parseVersion("v1.metadata.json.gz."))
                .hasMessageMatching("Invalid metadata file name:.*");

        assertThatThrownBy(() -> parseVersion("00003_409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json"))
                .hasMessageMatching("Invalid metadata file name:.*");
        assertThatThrownBy(() -> parseVersion("-00010-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json"))
                .hasMessageMatching("Invalid metadata file name:.*");
        assertThatThrownBy(() -> parseVersion("v-10.metadata.json"))
                .hasMessageMatching("Invalid metadata file name:.*");
    }

    @Test
    public void testGetLatestMetadataLocationWithCompressedMetadataFiles()
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystemFactory().create(SESSION);

        String standardDir = "memory:///standard/metadata";
        createEmptyFile(fileSystem, standardDir + "/00001-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json");
        createEmptyFile(fileSystem, standardDir + "/00002-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json.gz");
        createEmptyFile(fileSystem, standardDir + "/00009-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json.bak");
        createEmptyFile(fileSystem, standardDir + "/00009-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json.tmp");
        createEmptyFile(fileSystem, standardDir + "/snap-12345.avro");
        createEmptyFile(fileSystem, standardDir + "/.00009-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json.crc");
        assertThat(getLatestMetadataLocation(fileSystem, standardDir))
                .isEqualTo(standardDir + "/00002-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json.gz");

        createEmptyFile(fileSystem, standardDir + "/00003-409702ba-4735-4645-8f14-09537cc0b2c8.gz.metadata.json");
        assertThat(getLatestMetadataLocation(fileSystem, standardDir))
                .isEqualTo(standardDir + "/00003-409702ba-4735-4645-8f14-09537cc0b2c8.gz.metadata.json");

        String hadoopDir = "memory:///hadoop/metadata";
        createEmptyFile(fileSystem, hadoopDir + "/v1.metadata.json");
        createEmptyFile(fileSystem, hadoopDir + "/v2.metadata.json.gz");
        createEmptyFile(fileSystem, hadoopDir + "/v9.metadata.json.bak");
        createEmptyFile(fileSystem, hadoopDir + "/version-hint.text");
        assertThat(getLatestMetadataLocation(fileSystem, hadoopDir))
                .isEqualTo(hadoopDir + "/v2.metadata.json.gz");

        createEmptyFile(fileSystem, hadoopDir + "/v2.metadata.json");
        assertTrinoExceptionThrownBy(() -> getLatestMetadataLocation(fileSystem, hadoopDir))
                .hasErrorCode(ICEBERG_INVALID_METADATA)
                .hasMessageContaining("More than one latest metadata file found");

        String invalidDir = "memory:///invalid/metadata";
        createEmptyFile(fileSystem, invalidDir + "/00001-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json");
        createEmptyFile(fileSystem, invalidDir + "/not-a-version.metadata.json");
        assertTrinoExceptionThrownBy(() -> getLatestMetadataLocation(fileSystem, invalidDir))
                .hasErrorCode(ICEBERG_INVALID_METADATA)
                .hasMessageContaining("Invalid metadata file name: not-a-version.metadata.json");
    }

    @Test
    public void testHasFewManifests()
    {
        ManifestFile small = manifest(1, 1, 1);
        assertThat(hasFewManifests(new SnapshotManifests(nCopies(3, small), nCopies(3, small)))).isTrue();
        assertThat(hasFewManifests(new SnapshotManifests(nCopies(4, small), List.of()))).isFalse();
        assertThat(hasFewManifests(new SnapshotManifests(List.of(small), nCopies(4, small)))).isFalse();

        // The files of all manifests count, including deleted entries, which are decoded too
        assertThat(hasFewManifests(new SnapshotManifests(List.of(manifest(1000, 1000, 1000)), List.of(manifest(1095, 0, 0))))).isTrue();
        assertThat(hasFewManifests(new SnapshotManifests(List.of(manifest(1000, 1000, 1000)), List.of(manifest(1096, 0, 0))))).isFalse();
        assertThat(hasFewManifests(new SnapshotManifests(List.of(manifest(100, 0, 10_000)), List.of()))).isFalse();

        // Any missing count may hide many files
        assertThat(hasFewManifests(new SnapshotManifests(List.of(manifestFile("manifest", ImmutableMap.of(EXISTING_FILES_COUNT, 1, DELETED_FILES_COUNT, 1))), List.of()))).isFalse();
        assertThat(hasFewManifests(new SnapshotManifests(List.of(manifestFile("manifest", ImmutableMap.of(ADDED_FILES_COUNT, 1, DELETED_FILES_COUNT, 1))), List.of()))).isFalse();
        assertThat(hasFewManifests(new SnapshotManifests(List.of(manifestFile("manifest", ImmutableMap.of(ADDED_FILES_COUNT, 1, EXISTING_FILES_COUNT, 1))), List.of()))).isFalse();
    }

    private static ManifestFile manifest(int addedFiles, int existingFiles, int deletedFiles)
    {
        return manifestFile("manifest", ImmutableMap.of(ADDED_FILES_COUNT, addedFiles, EXISTING_FILES_COUNT, existingFiles, DELETED_FILES_COUNT, deletedFiles));
    }

    @Test
    public void testColumnMetadataTimeZone()
    {
        Schema schema = new Schema(
                NestedField.required(1, "id", Types.LongType.get()),
                NestedField.required(2, "ts", Types.TimestampType.withZone()),
                NestedField.required(3, "nested", Types.ListType.ofRequired(4, Types.TimestampType.withZone())),
                NestedField.required(5, "local_ts", Types.TimestampType.withoutZone()));

        assertThat(getColumnMetadatas(schema, Optional.empty(), TESTING_TYPE_MANAGER, 2))
                .extracting(ColumnMetadata::getName, ColumnMetadata::getTimeZone)
                .containsExactly(
                        tuple("id", Optional.empty()),
                        tuple("ts", Optional.of(UTC_KEY)),
                        tuple("nested", Optional.of(UTC_KEY)),
                        tuple("local_ts", Optional.empty()),
                        tuple("$path", Optional.empty()),
                        tuple("$file_modified_time", Optional.of(UTC_KEY)));
    }

    @Test
    public void testGetProjectedColumns()
    {
        Schema schema = new Schema(
                NestedField.required(1, "id", Types.LongType.get()),
                NestedField.required(2, "nested", Types.StructType.of(
                        NestedField.required(3, "value", Types.StringType.get()),
                        NestedField.required(4, "list", Types.ListType.ofRequired(5, Types.StringType.get())),
                        NestedField.required(6, "nested", Types.StructType.of(
                                NestedField.required(7, "value", Types.StringType.get()))))));

        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(1)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(tuple(1, "id", 1, ImmutableList.of()));
        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(2)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(tuple(2, "nested", 2, ImmutableList.of()));
        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(3)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(tuple(3, "value", 2, ImmutableList.of(3)));
        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(4)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(tuple(4, "list", 2, ImmutableList.of(4)));
        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(5)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(tuple(5, "element", 2, ImmutableList.of(4, 5)));
        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(6)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(tuple(6, "nested", 2, ImmutableList.of(6)));
        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(7)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(tuple(7, "value", 2, ImmutableList.of(6, 7)));

        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(3, 7)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(
                        tuple(3, "value", 2, ImmutableList.of(3)),
                        tuple(7, "value", 2, ImmutableList.of(6, 7)));

        assertThat(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(1, 4, 5)))
                .extracting(IcebergColumnHandle::getId, IcebergColumnHandle::getName, column -> column.getBaseColumnId(), IcebergColumnHandle::getPath)
                .containsExactly(
                        tuple(1, "id", 1, ImmutableList.of()),
                        tuple(4, "list", 2, ImmutableList.of(4)),
                        tuple(5, "element", 2, ImmutableList.of(4, 5)));
    }

    @Test
    public void testSchemaFromHandlesMergesProjectedColumns()
    {
        Schema schema = new Schema(
                NestedField.required(1, "id", Types.LongType.get()),
                NestedField.required(2, "nested", Types.StructType.of(
                        NestedField.required(3, "value", Types.StringType.get()),
                        NestedField.required(4, "list", Types.ListType.ofRequired(5, Types.StringType.get())),
                        NestedField.required(6, "nested", Types.StructType.of(
                                NestedField.required(7, "value", Types.StringType.get()),
                                NestedField.required(8, "other", Types.StringType.get()))))));

        Schema projected = schemaFromHandles(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(7, 3)));
        assertThat(TypeUtil.indexById(projected.asStruct()).keySet()).containsExactlyInAnyOrder(2, 3, 6, 7);
        assertThat(projected.findColumnName(3)).isEqualTo("nested.value");
        assertThat(projected.findColumnName(7)).isEqualTo("nested.nested.value");

        Schema overlapping = schemaFromHandles(getProjectedColumns(schema, TESTING_TYPE_MANAGER, ImmutableSet.of(7, 6, 1)));
        assertThat(TypeUtil.indexById(overlapping.asStruct()).keySet()).containsExactlyInAnyOrder(1, 2, 6, 7, 8);
    }

    @Test
    public void testParquetDictionaryDisabledColumnsWithVariant()
    {
        Schema schema = new Schema(
                NestedField.optional(1, "plain", Types.StringType.get()),
                NestedField.optional(2, "payload", Types.VariantType.get()),
                NestedField.optional(3, "a-b", Types.VariantType.get()),
                NestedField.optional(4, "nested", Types.StructType.of(
                        NestedField.optional(5, "payload", Types.VariantType.get()))),
                NestedField.optional(6, "items", Types.ListType.ofOptional(7, Types.VariantType.get())),
                NestedField.optional(8, "attributes", Types.MapType.ofOptional(9, 10, Types.StringType.get(), Types.VariantType.get())));

        assertThat(disabledColumns(schema, ImmutableMap.of(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "plain", "false")))
                .containsExactly("plain");
        assertThat(disabledColumns(schema, ImmutableMap.of(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "plain", "true")))
                .isEmpty();
        assertThat(disabledColumns(schema, ImmutableMap.of(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "payload", "false")))
                .containsExactly("payload");
        assertThat(disabledColumns(schema, ImmutableMap.of(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "a-b", "false")))
                .containsExactly("a_x2Db");
        assertThat(disabledColumns(schema, ImmutableMap.of(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "nested.payload", "false")))
                .containsExactly("nested.payload");
        assertThat(disabledColumns(schema, ImmutableMap.of(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "items.element", "false")))
                .containsExactly("items.list.element");
        assertThat(disabledColumns(schema, ImmutableMap.of(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX + "attributes.value", "false")))
                .containsExactly("attributes.key_value.value");
    }

    private static Set<String> disabledColumns(Schema schema, Map<String, String> properties)
    {
        return resolveParquetDictionaryDisabledColumns(schema, convert(schema, "table"), getParquetDictionaryDisabledColumnNames(properties));
    }

    private static void createEmptyFile(TrinoFileSystem fileSystem, String location)
            throws IOException
    {
        fileSystem.newOutputFile(Location.of(location)).create().close();
    }
}
