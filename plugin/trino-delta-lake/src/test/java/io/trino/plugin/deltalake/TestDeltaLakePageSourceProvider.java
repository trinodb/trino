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
import io.airlift.testing.TempFile;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.filesystem.local.LocalOutputFile;
import io.trino.metadata.TableHandle;
import io.trino.parquet.writer.ParquetSchemaConverter;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.hive.HiveTransactionHandle;
import io.trino.plugin.hive.TransformConnectorPageSource;
import io.trino.plugin.hive.parquet.ParquetPageSource;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.plugin.deltalake.DeltaLakeColumnHandle.pathColumnHandle;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.TestDeltaLakeNodeLocalDynamicSplitPruning.createParquetWriter;
import static io.trino.plugin.deltalake.TestDeltaLakeNodeLocalDynamicSplitPruning.createTestingPageSource;
import static io.trino.plugin.deltalake.metastore.DeltaTableType.MANAGED_TABLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static org.assertj.core.api.Assertions.assertThat;

final class TestDeltaLakePageSourceProvider
{
    @Test
    void testCoveredBytesOfDirectAndTransformedParquetSource()
            throws IOException
    {
        int rowCount = 4_096;
        int dictionarySize = 1_024;
        String dataColumnName = "a_varchar";
        DeltaLakeColumnHandle dataColumnHandle = new DeltaLakeColumnHandle(dataColumnName, VARCHAR, OptionalInt.empty(), dataColumnName, VARCHAR, REGULAR, Optional.empty());
        ParquetSchemaConverter schemaConverter = new ParquetSchemaConverter(
                ImmutableList.of(VARCHAR),
                ImmutableList.of(dataColumnName),
                false,
                false);

        DeltaLakeConfig deltaLakeConfig = new DeltaLakeConfig();
        HiveTransactionHandle transaction = new HiveTransactionHandle(false);
        try (TempFile file = new TempFile()) {
            Files.delete(file.path());

            TrinoOutputFile outputFile = new LocalOutputFile(file.file());
            TrinoInputFile inputFile = new LocalInputFile(file.file());

            try (ParquetWriter writer = createParquetWriter(outputFile, schemaConverter)) {
                BlockBuilder dataBuilder = VARCHAR.createBlockBuilder(null, rowCount);
                for (int row = 0; row < rowCount; row++) {
                    VARCHAR.writeString(dataBuilder, dictionaryValue(row % dictionarySize));
                }
                writer.write(new Page(dataBuilder.build()));
            }
            DeltaLakeSplit split = new DeltaLakeSplit(
                    inputFile.location().toString(),
                    0,
                    inputFile.length(),
                    inputFile.length(),
                    Optional.empty(),
                    0,
                    Optional.empty(),
                    Optional.empty(),
                    SplitWeight.standard(),
                    TupleDomain.all(),
                    ImmutableMap.of());

            MetadataEntry metadataEntry = new MetadataEntry(
                    "id",
                    "name",
                    "description",
                    new MetadataEntry.Format("provider", ImmutableMap.of()),
                    "{\"type\":\"struct\",\"fields\":[{\"name\":\"a_varchar\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}",
                    ImmutableList.of(),
                    ImmutableMap.of(),
                    0);
            TableHandle tableHandle = new TableHandle(
                    TEST_CATALOG_HANDLE,
                    new DeltaLakeTableHandle(
                            "test_schema_name",
                            "unpartitioned_table",
                            MANAGED_TABLE,
                            "test_location",
                            metadataEntry,
                            new ProtocolEntry(1, 2, Optional.empty(), Optional.empty()),
                            TupleDomain.all(),
                            TupleDomain.all(),
                            false,
                            Optional.of(Set.of(dataColumnHandle)),
                            Optional.empty(),
                            0,
                            false),
                    transaction);

            // Reading the stored column as is leaves the Parquet source unwrapped, so it covers pages for the split memory Delta was given
            MemoryContext splitMemory = new AtomicLong()::set;
            long directCovered;
            try (ConnectorPageSource direct = createTestingPageSource(transaction, deltaLakeConfig, split, tableHandle, ImmutableList.of(dataColumnHandle), DynamicFilter.EMPTY, splitMemory)) {
                assertThat(direct).isInstanceOf(ParquetPageSource.class);
                SourcePage page = direct.getNextSourcePage();
                page.getBlock(0);
                directCovered = direct.coveredBytes(splitMemory, page);
                assertThat(directCovered).isPositive();
            }

            // A synthesized column puts the Parquet source behind a transform, which passes on the coverage of the data column
            AtomicLong transformedBytes = new AtomicLong();
            MemoryContext transformedMemory = transformedBytes::set;
            SourcePage page;
            ConnectorPageSource transformed = createTestingPageSource(
                    transaction,
                    deltaLakeConfig,
                    split,
                    tableHandle,
                    ImmutableList.of(dataColumnHandle, pathColumnHandle()),
                    DynamicFilter.EMPTY,
                    transformedMemory);
            try (transformed) {
                assertThat(transformed).isInstanceOf(TransformConnectorPageSource.class);
                page = transformed.getNextSourcePage();
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(VARCHAR.getSlice(page.getBlock(0), position).toStringUtf8()).isEqualTo(dictionaryValue(position % dictionarySize));
                    assertThat(VARCHAR.getSlice(page.getBlock(1), position).toStringUtf8()).isEqualTo(split.path());
                }
                assertThat(transformedBytes.get()).isPositive();
                assertThat(transformed.coveredBytes(transformedMemory, page))
                        .isEqualTo(directCovered)
                        .isLessThanOrEqualTo(page.getRetainedSizeInBytes())
                        .isLessThanOrEqualTo(transformedBytes.get());
                assertThat(transformed.coveredBytes(MemoryContext.NO_LIMIT, page)).isZero();
            }
            assertThat(transformed.coveredBytes(transformedMemory, page)).isZero();
            assertThat(transformedBytes.get()).isZero();
        }
    }

    private static String dictionaryValue(int entry)
    {
        return "%04d".formatted(entry) + "x".repeat(60);
    }
}
