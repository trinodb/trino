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
package io.trino.plugin.hive.orc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.orc.OrcWriter;
import io.trino.orc.OrcWriterOptions;
import io.trino.orc.OrcWriterStats;
import io.trino.orc.OutputStreamOrcDataSink;
import io.trino.orc.metadata.CompressionKind;
import io.trino.orc.metadata.OrcType;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.AcidInfo;
import io.trino.plugin.hive.AcidInfo.OriginalFileInfo;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.HivePageSourceFactory;
import io.trino.plugin.hive.Schema;
import io.trino.plugin.hive.TransformConnectorPageSource;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.type.Type;
import io.trino.tpch.Nation;
import io.trino.tpch.NationColumn;
import io.trino.tpch.NationGenerator;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.Resources.getResource;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.orc.OrcWriteValidation.OrcWriteValidationMode.BOTH;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.util.HiveTypeTranslator.toHiveType;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.tpch.NationColumn.COMMENT;
import static io.trino.tpch.NationColumn.NAME;
import static io.trino.tpch.NationColumn.NATION_KEY;
import static io.trino.tpch.NationColumn.REGION_KEY;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestOrcPageSourceFactory
{
    private static final Map<NationColumn, Integer> ALL_COLUMNS = ImmutableMap.of(NATION_KEY, 0, NAME, 1, REGION_KEY, 2, COMMENT, 3);

    @Test
    public void testFullFileRead()
            throws IOException
    {
        assertRead(ImmutableMap.of(NATION_KEY, 0, NAME, 1, REGION_KEY, 2, COMMENT, 3), OptionalLong.empty(), Optional.empty(), _ -> false);
    }

    @Test
    public void testSingleColumnRead()
            throws IOException
    {
        assertRead(ImmutableMap.of(REGION_KEY, ALL_COLUMNS.get(REGION_KEY)), OptionalLong.empty(), Optional.empty(), _ -> false);
    }

    /**
     * tests file stats based pruning works fine
     */
    @Test
    public void testFullFileSkipped()
            throws IOException
    {
        assertRead(ALL_COLUMNS, OptionalLong.of(100L), Optional.empty(), _ -> false);
    }

    /**
     * Tests stripe stats and row groups stats based pruning works fine
     */
    @Test
    public void testSomeStripesAndRowGroupRead()
            throws IOException
    {
        assertRead(ALL_COLUMNS, OptionalLong.of(5L), Optional.empty(), _ -> false);
    }

    @Test
    public void testPrunedSplitReleasesReaderAtOpen()
            throws IOException
    {
        AtomicLong splitBytes = new AtomicLong(-1);
        try (ConnectorPageSource pageSource = openNationFile(OptionalLong.of(100L), splitBytes::set)) {
            // No stripe can match, so the reader closes and releases its split memory before the first read
            assertThat(pageSource.isFinished()).isTrue();
            assertThat(splitBytes).hasValue(0);
            assertThat(pageSource.getNextSourcePage()).isNull();
            assertThat(pageSource.getCompletedPositions()).hasValue(0);
            // The file footer was still read
            assertThat(pageSource.getCompletedBytes()).isPositive();
        }
    }

    @Test
    public void testDiscardedLastPageFinishesSplit()
            throws IOException
    {
        // Like a bucket adapter that keeps no row of the split
        try (ConnectorPageSource pageSource = TransformConnectorPageSource.create(openNationFile(OptionalLong.empty(), MemoryContext.NO_LIMIT), _ -> null)) {
            while (pageSource.getCompletedPositions().orElseThrow() < 25_000) {
                assertThat(pageSource.isFinished()).isFalse();
                assertThat(pageSource.getNextSourcePage()).isNull();
            }
            // Discarding the last page releases the reader without another poll
            assertThat(pageSource.isFinished()).isTrue();
        }
    }

    @Test
    public void testCoveredBytesOfSharedDictionary()
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location location = Location.of("memory:///dictionary.orc");
        List<String> names = ImmutableList.of("name", "distinct_name");
        List<Type> types = ImmutableList.of(VARCHAR, VARCHAR);
        try (OrcWriter writer = new OrcWriter(
                OutputStreamOrcDataSink.create(fileSystem.newOutputFile(location)),
                names,
                types,
                OrcType.createRootOrcType(names, types),
                CompressionKind.NONE,
                new OrcWriterOptions(),
                ImmutableMap.of(),
                false,
                BOTH,
                new OrcWriterStats())) {
            // a few distinct values, so the writer encodes the first column with a dictionary, and the second directly
            BlockBuilder values = VARCHAR.createBlockBuilder(null, 1000);
            BlockBuilder distinctValues = VARCHAR.createBlockBuilder(null, 1000);
            for (int i = 0; i < 1000; i++) {
                VARCHAR.writeString(values, "name " + (i % 7));
                VARCHAR.writeString(distinctValues, "distinct name " + i);
            }
            writer.write(new Page(values.build(), distinctValues.build()));
        }
        long fileSize = fileSystem.newInputFile(location).length();

        MemoryContext splitMemory = _ -> {};
        // A plain table needs no Hive transform, which would hide the ORC source
        ConnectorPageSource pageSource = new OrcPageSourceFactory(new OrcReaderConfig(), fileSystemFactory, new FileFormatDataSourceStats(), new HiveConfig())
                .createPageSource(
                        SESSION,
                        location,
                        0,
                        fileSize,
                        fileSize,
                        12345,
                        new Schema(ORC.getSerde(), false, ImmutableMap.of()),
                        ImmutableList.of(
                                createBaseColumn("name", 0, toHiveType(VARCHAR), VARCHAR, REGULAR, Optional.empty()),
                                createBaseColumn("distinct_name", 1, toHiveType(VARCHAR), VARCHAR, REGULAR, Optional.empty())),
                        TupleDomain.all(),
                        Optional.empty(),
                        OptionalInt.empty(),
                        NO_ACID_TRANSACTION,
                        splitMemory)
                .orElseThrow();
        SourcePage page;
        try (pageSource) {
            page = pageSource.getNextSourcePage();
            assertThat(pageSource.coveredBytes(splitMemory, page)).isZero();
            // The values come from the stripe dictionary that the reader holds in split memory
            VariableWidthBlock dictionary = (VariableWidthBlock) page.getBlock(0).getUnderlyingValueBlock();
            long dictionaryBytes = sizeOf(dictionary.getRawSlice().byteArray()) + sizeOf(dictionary.getRawOffsets());
            assertThat(pageSource.coveredBytes(splitMemory, page)).isPositive().isEqualTo(dictionaryBytes);
            // The reader keeps no copy of directly encoded values
            assertThat(page.getBlock(1)).isInstanceOf(VariableWidthBlock.class);
            assertThat(pageSource.coveredBytes(splitMemory, page)).isEqualTo(dictionaryBytes);
            // Another split context does not hold the reader's memory
            assertThat(pageSource.coveredBytes(_ -> {}, page)).isZero();

            // Only the current page is covered
            SourcePage previous = page;
            page = pageSource.getNextSourcePage();
            assertThat(pageSource.coveredBytes(splitMemory, previous)).isZero();
            assertThat(pageSource.coveredBytes(splitMemory, page)).isZero();
            page.getPage();
            assertThat(pageSource.coveredBytes(splitMemory, page)).isEqualTo(dictionaryBytes);
            // A selected row still references the dictionary
            page.selectPositions(new int[] {1}, 0, 1);
            assertThat(pageSource.coveredBytes(splitMemory, page)).isEqualTo(dictionaryBytes);
        }
        assertThat(pageSource.coveredBytes(splitMemory, page)).isZero();
    }

    @Test
    public void testDeletedRows()
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location fileLocation = copyResource(fileSystemFactory, "nationFile25kRowsSortedOnNationKey/bucket_00000");
        long fileLength = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newInputFile(fileLocation).length();

        Location deleteFile3 = copyResource(fileSystemFactory, "nation_delete_deltas/delete_delta_0000003_0000003_0000/bucket_00000");
        Location deleteFile4 = copyResource(fileSystemFactory, "nation_delete_deltas/delete_delta_0000004_0000004_0000/bucket_00000");
        Optional<AcidInfo> acidInfo = AcidInfo.builder(deleteFile3.parentDirectory().parentDirectory())
                .addDeleteDelta(deleteFile3.parentDirectory())
                .addDeleteDelta(deleteFile4.parentDirectory())
                .build();

        List<Nation> actual = readFile(fileSystemFactory, ALL_COLUMNS, OptionalLong.empty(), acidInfo, fileLocation, fileLength);

        List<Nation> expected = expectedResult(OptionalLong.empty(), nationKey -> nationKey == 5 || nationKey == 19, 1000);
        assertEqualsByColumns(ALL_COLUMNS.keySet(), actual, expected);
    }

    @Test
    public void testReadWithAcidVersionValidationHive3()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location fileLocation = copyResource(fileSystemFactory, "acid_version_validation/acid_version_hive_3/00000_0");

        Optional<AcidInfo> acidInfo = AcidInfo.builder(fileLocation.parentDirectory())
                .setOrcAcidVersionValidated(false)
                .build();

        List<Nation> result = readFile(fileSystemFactory, Map.of(), OptionalLong.empty(), acidInfo, fileLocation, 625);
        assertThat(result).hasSize(1);
    }

    @Test
    public void testReadWithAcidVersionValidationNoVersionInMetadata()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location fileLocation = copyResource(fileSystemFactory, "acid_version_validation/no_orc_acid_version_in_metadata/00000_0");

        Optional<AcidInfo> acidInfo = AcidInfo.builder(fileLocation.parentDirectory())
                .setOrcAcidVersionValidated(false)
                .build();

        assertThatThrownBy(() -> readFile(fileSystemFactory, Map.of(), OptionalLong.empty(), acidInfo, fileLocation, 730))
                .hasMessageMatching("Hive transactional tables are supported since Hive 3.0. Expected `hive.acid.version` in ORC metadata" +
                        " in .*/acid_version_validation/no_orc_acid_version_in_metadata/00000_0 to be >=2 but was <empty>." +
                        " If you have upgraded from an older version of Hive, make sure a major compaction has been run at least once after the upgrade.");
    }

    @Test
    public void testFullFileReadOriginalFilesTable()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location fileLocation = copyResource(fileSystemFactory, "fullacidNationTableWithOriginalFiles/000000_0");
        Location deleteDeltaLocation = copyResource(fileSystemFactory, "fullacidNationTableWithOriginalFiles/delete_delta_10000001_10000001_0000/bucket_00000");
        Location tablePath = fileLocation.parentDirectory();

        AcidInfo acidInfo = AcidInfo.builder(tablePath)
                .addDeleteDelta(deleteDeltaLocation.parentDirectory())
                .addOriginalFile(fileLocation, 1780, 0)
                .setOrcAcidVersionValidated(true)
                .buildWithRequiredOriginalFiles(0);

        List<Nation> expected = expectedResult(OptionalLong.empty(), nationKey -> nationKey == 24, 1);
        List<Nation> result = readFile(fileSystemFactory, ALL_COLUMNS, OptionalLong.empty(), Optional.of(acidInfo), fileLocation, 1780);

        assertThat(result).hasSize(expected.size());
        int deletedRowKey = 24;
        String deletedRowNameColumn = "UNITED STATES";
        assertThat(result.stream().anyMatch(acidNationRow -> acidNationRow.name().equals(deletedRowNameColumn) && acidNationRow.nationKey() == deletedRowKey))
                .describedAs("Deleted row shouldn't be present in the result")
                .isFalse();
    }

    @Test
    public void testOriginalFileWithAcidSchema()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location fileLocation = copyResource(fileSystemFactory, "nationFile25kRowsSortedOnNationKey/bucket_00000");
        long fileLength = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newInputFile(fileLocation).length();

        AcidInfo acidInfo = AcidInfo.builder(fileLocation.parentDirectory().parentDirectory())
                .buildWithOriginalFiles(0, List.of(new OriginalFileInfo(fileLocation.fileName(), fileLength)));

        assertThatThrownBy(() -> readFile(fileSystemFactory, ALL_COLUMNS, OptionalLong.empty(), Optional.of(acidInfo), fileLocation, fileLength))
                .hasMessage("Original file is an ACID file: " + fileLocation);
    }

    private static void assertRead(Map<NationColumn, Integer> columns, OptionalLong nationKeyPredicate, Optional<AcidInfo> acidInfo, LongPredicate deletedRows)
            throws IOException
    {
        List<Nation> actual = readFile(columns, nationKeyPredicate, acidInfo);

        List<Nation> expected = expectedResult(nationKeyPredicate, deletedRows, 1000);

        assertEqualsByColumns(columns.keySet(), actual, expected);
    }

    private static List<Nation> expectedResult(OptionalLong nationKeyPredicate, LongPredicate deletedRows, int replicationFactor)
    {
        List<Nation> expected = new ArrayList<>();
        for (Nation nation : ImmutableList.copyOf(new NationGenerator().iterator())) {
            if (nationKeyPredicate.isPresent() && nationKeyPredicate.orElseThrow() != nation.nationKey()) {
                continue;
            }
            if (deletedRows.test(nation.nationKey())) {
                continue;
            }
            expected.addAll(nCopies(replicationFactor, nation));
        }
        return expected;
    }

    private static List<Nation> readFile(Map<NationColumn, Integer> columns, OptionalLong nationKeyPredicate, Optional<AcidInfo> acidInfo)
            throws IOException
    {
        // This file has the contains the TPC-H nation table which each row repeated 1000 times
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location fileLocation = copyResource(fileSystemFactory, "nationFile25kRowsSortedOnNationKey/bucket_00000");
        long fileLength = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newInputFile(fileLocation).length();
        return readFile(fileSystemFactory, columns, nationKeyPredicate, acidInfo, fileLocation, fileLength);
    }

    private static List<Nation> readFile(
            TrinoFileSystemFactory fileSystemFactory,
            Map<NationColumn, Integer> columns,
            OptionalLong nationKeyPredicate,
            Optional<AcidInfo> acidInfo,
            Location location,
            long fileSize)
    {
        List<String> columnNames = columns.entrySet().stream()
                .map(entry -> toHiveColumnHandle(entry.getKey(), entry.getValue()))
                .map(HiveColumnHandle::getName)
                .collect(toImmutableList());

        ConnectorPageSource pageSource = createPageSource(fileSystemFactory, columns, nationKeyPredicate, acidInfo, location, fileSize, MemoryContext.NO_LIMIT);

        int nationKeyColumn = columnNames.indexOf("n_nationkey");
        int nameColumn = columnNames.indexOf("n_name");
        int regionKeyColumn = columnNames.indexOf("n_regionkey");
        int commentColumn = columnNames.indexOf("n_comment");

        ImmutableList.Builder<Nation> rows = ImmutableList.builder();
        while (!pageSource.isFinished()) {
            SourcePage page = pageSource.getNextSourcePage();
            if (page == null) {
                continue;
            }

            for (int position = 0; position < page.getPositionCount(); position++) {
                long nationKey = -42;
                if (nationKeyColumn >= 0) {
                    nationKey = BIGINT.getLong(page.getBlock(nationKeyColumn), position);
                }

                String name = "<not read>";
                if (nameColumn >= 0) {
                    name = VARCHAR.getSlice(page.getBlock(nameColumn), position).toStringUtf8();
                }

                long regionKey = -42;
                if (regionKeyColumn >= 0) {
                    regionKey = BIGINT.getLong(page.getBlock(regionKeyColumn), position);
                }

                String comment = "<not read>";
                if (commentColumn >= 0) {
                    comment = VARCHAR.getSlice(page.getBlock(commentColumn), position).toStringUtf8();
                }

                rows.add(new Nation(position, nationKey, name, regionKey, comment));
            }
        }
        return rows.build();
    }

    private static ConnectorPageSource openNationFile(OptionalLong nationKeyPredicate, MemoryContext memoryContext)
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location fileLocation = copyResource(fileSystemFactory, "nationFile25kRowsSortedOnNationKey/bucket_00000");
        long fileLength = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newInputFile(fileLocation).length();
        return createPageSource(fileSystemFactory, ALL_COLUMNS, nationKeyPredicate, Optional.empty(), fileLocation, fileLength, memoryContext);
    }

    private static ConnectorPageSource createPageSource(
            TrinoFileSystemFactory fileSystemFactory,
            Map<NationColumn, Integer> columns,
            OptionalLong nationKeyPredicate,
            Optional<AcidInfo> acidInfo,
            Location location,
            long fileSize,
            MemoryContext memoryContext)
    {
        TupleDomain<HiveColumnHandle> tupleDomain = TupleDomain.all();
        if (nationKeyPredicate.isPresent()) {
            tupleDomain = TupleDomain.withColumnDomains(ImmutableMap.of(toHiveColumnHandle(NATION_KEY, 0), Domain.singleValue(INTEGER, nationKeyPredicate.orElseThrow())));
        }

        List<HiveColumnHandle> columnHandles = columns.entrySet().stream()
                .map(entry -> toHiveColumnHandle(entry.getKey(), entry.getValue()))
                .collect(toImmutableList());

        HivePageSourceFactory pageSourceFactory = new OrcPageSourceFactory(
                new OrcReaderConfig(),
                fileSystemFactory,
                new FileFormatDataSourceStats(),
                new HiveConfig());

        return pageSourceFactory.createPageSource(
                        SESSION,
                        location,
                        0,
                        fileSize,
                        fileSize,
                        12345,
                        createSchema(),
                        columnHandles,
                        tupleDomain,
                        acidInfo,
                        OptionalInt.empty(),
                        NO_ACID_TRANSACTION,
                        memoryContext)
                .orElseThrow();
    }

    private static HiveColumnHandle toHiveColumnHandle(NationColumn nationColumn, int hiveColumnIndex)
    {
        Type trinoType = switch (nationColumn.getType().getBase()) {
            case IDENTIFIER -> BIGINT;
            case VARCHAR -> VARCHAR;
            default -> throw new IllegalStateException("Unexpected value: " + nationColumn.getType().getBase());
        };

        return createBaseColumn(
                nationColumn.getColumnName(),
                hiveColumnIndex,
                toHiveType(trinoType),
                trinoType,
                REGULAR,
                Optional.empty());
    }

    private static Schema createSchema()
    {
        return new Schema(ORC.getSerde(), true, ImmutableMap.of());
    }

    private static void assertEqualsByColumns(Set<NationColumn> columns, List<Nation> actualRows, List<Nation> expectedRows)
    {
        assertThat(actualRows.size())
                .describedAs("row count")
                .isEqualTo(expectedRows.size());
        for (int i = 0; i < actualRows.size(); i++) {
            Nation actual = actualRows.get(i);
            Nation expected = expectedRows.get(i);
            assertThat(actual.nationKey()).isEqualTo(columns.contains(NATION_KEY) ? expected.nationKey() : -42);
            assertThat(actual.name()).isEqualTo(columns.contains(NAME) ? expected.name() : "<not read>");
            assertThat(actual.regionKey()).isEqualTo(columns.contains(REGION_KEY) ? expected.regionKey() : -42);
            assertThat(actual.comment()).isEqualTo(columns.contains(COMMENT) ? expected.comment() : "<not read>");
        }
    }

    private static Location copyResource(TrinoFileSystemFactory fileSystemFactory, String resourceName)
            throws IOException
    {
        Location location = Location.of("memory:///" + resourceName);
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        try (OutputStream outputStream = fileSystem.newOutputFile(location).create()) {
            Resources.copy(getResource(resourceName), outputStream);
        }
        return location;
    }
}
