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

import io.airlift.json.JsonMapperProvider;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.parquet.TrinoParquetDataSource;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.apache.parquet.column.statistics.Statistics;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * V2 checkpoints whose file actions are split over several sidecar files
 */
final class TestDeltaLakeV2CheckpointSidecars
        extends AbstractTestQueryFramework
{
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();
    private static final int MAX_ACTIONS_PER_SIDECAR = 3;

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
                .addDeltaProperty("delta.checkpoint.v2-sidecar-max-actions", String.valueOf(MAX_ACTIONS_PER_SIDECAR))
                .build();
    }

    @Test
    void testCheckpointWithSeveralSidecars()
            throws IOException
    {
        try (TestTable table = newTrinoTable(
                "test_v2_checkpoint_sidecars",
                "(id integer, part varchar) WITH (checkpoint_policy = 'v2', checkpoint_interval = 10, partitioned_by = ARRAY['part'])")) {
            Path transactionLog = Path.of(getTableLocation(table.getName()).replace("file://", "")).resolve("_delta_log");
            // Versions 1 to 7 each add a file
            for (int i = 1; i <= 7; i++) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (" + i + ", 'p" + (i % 3) + "')", 1);
            }
            // Versions 8 to 10 each remove a file
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 1", 1);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 2", 1);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 3", 1);

            // 4 active files and 3 tombstones
            assertSidecars(transactionLog, 10, 7);

            // Only the checkpoint is left to read the table from
            for (int version = 0; version <= 10; version++) {
                Files.delete(transactionLog.resolve("%020d.json".formatted(version)));
            }
            assertUpdate("CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + table.getName() + "')");
            assertQuery("SELECT * FROM " + table.getName(), "VALUES (4, 'p1'), (5, 'p2'), (6, 'p0'), (7, 'p1')");
            assertQuery("SELECT count(*) FROM " + table.getName() + " WHERE part = 'p1'", "VALUES 2");

            // The next checkpoint reads all the sidecars of the previous one
            for (int i = 8; i <= 17; i++) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES (" + i + ", 'p" + (i % 3) + "')", 1);
            }
            assertSidecars(transactionLog, 20, 17);
            assertQuery("SELECT count(*), sum(id) FROM " + table.getName(), "VALUES (14, 147)");
        }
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
            assertThat(sidecars).extracting(TestDeltaLakeV2CheckpointSidecars::partitionRangeAndRemoves)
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

    /**
     * Checks the checkpoint of the version spreads its file actions over {@code ceil(actions / MAX_ACTIONS_PER_SIDECAR)} sidecars
     */
    private static void assertSidecars(Path transactionLog, long version, int actions)
            throws IOException
    {
        JsonNode lastCheckpoint = JSON_MAPPER.readTree(transactionLog.resolve("_last_checkpoint").toFile());
        assertThat(lastCheckpoint.get("version").asLong()).isEqualTo(version);
        Path checkpoint = transactionLog.resolve(lastCheckpoint.get("v2Checkpoint").get("path").asString());

        List<JsonNode> sidecars = Files.readAllLines(checkpoint).stream()
                .map(TestDeltaLakeV2CheckpointSidecars::readJson)
                .filter(action -> action.has("sidecar"))
                .map(action -> action.get("sidecar"))
                .collect(toImmutableList());
        int expectedSidecars = (actions + MAX_ACTIONS_PER_SIDECAR - 1) / MAX_ACTIONS_PER_SIDECAR;
        assertThat(sidecars).hasSize(expectedSidecars);
        assertThat(lastCheckpoint.get("size").asLong())
                // checkpointMetadata, metaData, protocol, file actions and sidecars
                .isEqualTo(3 + actions + expectedSidecars);

        List<String> names = sidecars.stream().map(sidecar -> sidecar.get("path").asString()).collect(toImmutableList());
        assertThat(names).doesNotHaveDuplicates();
        for (int part = 1; part <= expectedSidecars; part++) {
            String partPrefix = "%020d.checkpoint.%010d.%010d.".formatted(version, part, expectedSidecars);
            assertThat(names).anyMatch(name -> name.startsWith(partPrefix) && name.endsWith(".parquet"));
        }
        long sidecarActions = 0;
        for (JsonNode sidecar : sidecars) {
            Path sidecarFile = transactionLog.resolve("_sidecars").resolve(sidecar.get("path").asString());
            assertThat(sidecar.get("sizeInBytes").asLong()).isEqualTo(Files.size(sidecarFile));
            long rows = countRows(sidecarFile);
            assertThat(rows).isBetween(1L, (long) MAX_ACTIONS_PER_SIDECAR);
            sidecarActions += rows;
        }
        assertThat(sidecarActions).isEqualTo(actions);
    }

    private static long countRows(Path parquetFile)
            throws IOException
    {
        TrinoParquetDataSource dataSource = new TrinoParquetDataSource(new LocalInputFile(parquetFile.toFile()), ParquetReaderOptions.defaultOptions(), new FileFormatDataSourceStats());
        return MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks().stream()
                .mapToLong(BlockMetadata::rowCount)
                .sum();
    }

    private static JsonNode readJson(String line)
    {
        return JSON_MAPPER.readTree(line);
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
}
