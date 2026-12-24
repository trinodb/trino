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

import io.trino.filesystem.local.LocalInputFile;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.parquet.TrinoParquetDataSource;
import io.trino.testing.sql.TestTable;
import org.apache.parquet.column.statistics.Statistics;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sidecar files whose file actions are sorted by partition values
 */
final class TestDeltaLakeV2CheckpointSortedSidecars
        extends BaseDeltaLakeV2CheckpointSidecarsTest
{
    TestDeltaLakeV2CheckpointSortedSidecars()
    {
        super(true);
    }

    @Test
    void testRangeSidecars()
            throws IOException
    {
        try (TestTable table = newTrinoTable(
                "test_v2_checkpoint_range_sidecars",
                "(id integer, part integer) WITH (checkpoint_policy = 'v2', checkpoint_interval = 10, partitioned_by = ARRAY['part'])")) {
            Path transactionLog = Path.of(getTableLocation(table.getName()).replace("file://", "")).resolve("_delta_log");
            // Versions 1 to 8 each add a file, with partition values in no particular order. 10 sorts before 2 and 9 as a string.
            int[] parts = {10, 2, 9, 10, 2, 9, 10, 2};
            for (int i = 0; i < parts.length; i++) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (" + i + ", " + parts[i] + ")", 1);
            }
            // Version 9 removes a file: 7 adds and 1 remove
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 2", 1);
            // Version 10 adds a file and writes the checkpoint: 8 adds and 1 remove
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (8, 9)", 1);
            assertSidecars(transactionLog, 10, 9);

            // Sorted by typed partition value, adds before removes: [2, 2, 2], [9, 9, 10], [10, 10, remove]
            List<Path> sidecars;
            try (Stream<Path> files = Files.list(transactionLog.resolve("_sidecars"))) {
                sidecars = files
                        .filter(path -> path.getFileName().toString().startsWith("%020d.".formatted(10)))
                        .sorted()
                        .collect(toImmutableList());
            }
            assertThat(sidecars).hasSize(3);
            assertThat(sidecars).extracting(TestDeltaLakeV2CheckpointSortedSidecars::partitionRangeAndRemoves)
                    .containsExactly(
                            new PartitionRangeAndRemoves(2, 2, 0),
                            new PartitionRangeAndRemoves(9, 10, 0),
                            new PartitionRangeAndRemoves(10, 10, 1));

            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertQuery("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part", "VALUES (2, 3), (9, 2), (10, 3)");
        }
    }

    private record PartitionRangeAndRemoves(int minPart, int maxPart, long removes) {}

    /**
     * Reads the range of {@code add.partitionValues_parsed.part} and the number of removes from the Parquet column statistics of a sidecar
     */
    private static PartitionRangeAndRemoves partitionRangeAndRemoves(Path sidecarFile)
    {
        try {
            TrinoParquetDataSource dataSource = new TrinoParquetDataSource(new LocalInputFile(sidecarFile.toFile()), ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats());
            List<BlockMetadata> blocks = MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks();
            Statistics<?> partStatistics = blocks.stream()
                    .flatMap(block -> block.columns().stream())
                    .filter(column -> column.getPath().toDotString().equalsIgnoreCase("add.partitionValues_parsed.part"))
                    .map(ColumnChunkMetadata::getStatistics)
                    .reduce((left, right) -> {
                        Statistics<?> merged = left.copy();
                        merged.mergeStatistics(right);
                        return merged;
                    })
                    .orElseThrow();
            long removes = blocks.stream()
                    .flatMap(block -> block.columns().stream())
                    .filter(column -> column.getPath().toDotString().equalsIgnoreCase("remove.path"))
                    .mapToLong(column -> column.getValueCount() - column.getStatistics().getNumNulls())
                    .sum();
            assertThat(partStatistics.getNumNulls()).isEqualTo(removes);
            return new PartitionRangeAndRemoves((Integer) partStatistics.genericGetMin(), (Integer) partStatistics.genericGetMax(), removes);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
