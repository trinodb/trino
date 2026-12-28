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
import com.google.common.collect.ImmutableSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.OptionalLong;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTableStatisticsReader
{
    @Test
    void testZeroRecordDataFileDoesNotDivideByZero(@TempDir Path tempDir)
    {
        Schema schema = new Schema(optional(1, "a", Types.LongType.get()));
        HadoopTables hadoopTables = new HadoopTables();
        Table table = hadoopTables.create(
                schema,
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                ImmutableMap.of(),
                tempDir.resolve("empty_file_table").toUri().toString());

        Metrics emptyFileMetrics = new Metrics(
                0L,
                ImmutableMap.of(1, 48L),
                ImmutableMap.of(1, 0L),
                ImmutableMap.of(1, 0L),
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableMap.of());
        DataFile emptyDataFile = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(tempDir.resolve("empty_file_table/data/empty.parquet").toUri().toString())
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(48L)
                .withRecordCount(0L)
                .withMetrics(emptyFileMetrics)
                .build();
        table.newFastAppend()
                .appendFile(emptyDataFile)
                .commit();

        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a"))
                .columnType(BIGINT)
                .build();
        TableStatistics statistics = TableStatisticsReader.makeTableStatistics(
                TESTING_TYPE_MANAGER,
                table,
                OptionalLong.of(table.currentSnapshot().snapshotId()),
                TupleDomain.all(),
                TupleDomain.all(),
                ImmutableSet.of(column),
                newDirectExecutorService());

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(0));
        assertThat(statistics.getColumnStatistics()).isEmpty();
    }
}
