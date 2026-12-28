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
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.hive.HiveTransactionHandle;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.TestingConnectorSession;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.parquet.ParquetReaderOptions.DEFAULT_FOOTER_READ_SIZE;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.metastore.DeltaTableType.MANAGED_TABLE;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_BAD_DATA;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_CANNOT_OPEN_SPLIT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDeltaLakePageSourceProvider
{
    private static final int ROW_COUNT = 500;
    private static final String PHYSICAL_INT_COLUMN = "col-int-physical";
    private static final String PHYSICAL_VARCHAR_COLUMN = "col-varchar-physical";
    private static final DeltaLakeColumnHandle INT_COLUMN = new DeltaLakeColumnHandle("a_int", INTEGER, OptionalInt.of(1), PHYSICAL_INT_COLUMN, INTEGER, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle VARCHAR_COLUMN = new DeltaLakeColumnHandle("a_varchar", VARCHAR, OptionalInt.of(2), PHYSICAL_VARCHAR_COLUMN, VARCHAR, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle MISSING_COLUMN = new DeltaLakeColumnHandle("a_missing", INTEGER, OptionalInt.of(3), "col-missing-physical", INTEGER, REGULAR, Optional.empty());

    @Test
    public void testIdColumnMappingSmallFileReadsOnce()
            throws Exception
    {
        MemoryFileSystem memoryFileSystem = new MemoryFileSystem();
        Location fileLocation = Location.of("memory:///table/small_id_mapped.parquet");
        long fileSize = writeIdMappedParquetFile(memoryFileSystem, fileLocation, ROW_COUNT);

        CountingFileSystem countingFileSystem = new CountingFileSystem(memoryFileSystem);
        ParquetReaderConfig readerConfig = new ParquetReaderConfig()
                .setUseBloomFilter(false)
                .setSmallFileThreshold(DataSize.of(8, DataSize.Unit.MEGABYTE));

        AtomicLong trackedMemory = new AtomicLong();
        MemoryContext memoryContext = trackedMemory::set;

        try (ConnectorPageSource pageSource = createPageSource(
                countingFileSystem,
                readerConfig,
                fileLocation,
                fileSize,
                ImmutableList.of(INT_COLUMN, VARCHAR_COLUMN, MISSING_COLUMN),
                TupleDomain.all(),
                memoryContext)) {
            assertThat(trackedMemory.get()).isGreaterThanOrEqualTo(fileSize);

            int rowsRead = 0;
            SourcePage page;
            while ((page = pageSource.getNextSourcePage()) != null) {
                Block intBlock = page.getBlock(0);
                Block varcharBlock = page.getBlock(1);
                Block missingBlock = page.getBlock(2);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(INTEGER.getInt(intBlock, position)).isEqualTo(rowsRead);
                    assertThat(VARCHAR.getSlice(varcharBlock, position).toStringUtf8()).isEqualTo("row-value-padding-" + rowsRead);
                    assertThat(missingBlock.isNull(position)).isTrue();
                    rowsRead++;
                }
            }
            assertThat(rowsRead).isEqualTo(ROW_COUNT);
        }

        assertThat(trackedMemory.get()).isEqualTo(0);
        assertThat(countingFileSystem.getOpenInputs()).isEqualTo(0);
        assertThat(countingFileSystem.getNewInputCalls()).isEqualTo(1);
        assertThat(countingFileSystem.getReadTailCalls()).isEqualTo(1);
        assertThat(countingFileSystem.getReadTailBytes()).isEqualTo(fileSize);
        assertThat(countingFileSystem.getReadFullyCalls()).isEqualTo(0);
    }

    @Test
    public void testIdColumnMappingLargeFileReadsFooterOnce()
            throws Exception
    {
        int largeRowCount = 3_000;
        MemoryFileSystem memoryFileSystem = new MemoryFileSystem();
        Location fileLocation = Location.of("memory:///table/large_id_mapped.parquet");
        long fileSize = writeIdMappedParquetFile(memoryFileSystem, fileLocation, largeRowCount);
        assertThat(fileSize).isGreaterThan(DEFAULT_FOOTER_READ_SIZE.toBytes());

        CountingFileSystem countingFileSystem = new CountingFileSystem(memoryFileSystem);
        ParquetReaderConfig readerConfig = new ParquetReaderConfig()
                .setUseBloomFilter(false)
                .setSmallFileThreshold(DataSize.ofBytes(1));

        AtomicLong trackedMemory = new AtomicLong();
        MemoryContext memoryContext = trackedMemory::set;

        try (ConnectorPageSource pageSource = createPageSource(
                countingFileSystem,
                readerConfig,
                fileLocation,
                fileSize,
                ImmutableList.of(INT_COLUMN, VARCHAR_COLUMN),
                TupleDomain.all(),
                memoryContext)) {
            int rowsRead = 0;
            SourcePage page;
            while ((page = pageSource.getNextSourcePage()) != null) {
                Block intBlock = page.getBlock(0);
                Block varcharBlock = page.getBlock(1);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(INTEGER.getInt(intBlock, position)).isEqualTo(rowsRead);
                    assertThat(VARCHAR.getSlice(varcharBlock, position).toStringUtf8()).isEqualTo("row-value-padding-" + rowsRead);
                    rowsRead++;
                }
            }
            assertThat(rowsRead).isEqualTo(largeRowCount);
        }

        assertThat(trackedMemory.get()).isEqualTo(0);
        assertThat(countingFileSystem.getOpenInputs()).isEqualTo(0);
        assertThat(countingFileSystem.getNewInputCalls()).isEqualTo(1);
        assertThat(countingFileSystem.getReadTailCalls()).isEqualTo(1);
        assertThat(countingFileSystem.getReadTailBytes()).isEqualTo(DEFAULT_FOOTER_READ_SIZE.toBytes());
        assertThat(countingFileSystem.getReadFullyCalls()).isGreaterThan(0);
    }

    @Test
    public void testIdColumnMappingAllRowGroupsPrunedClosesDataSource()
            throws Exception
    {
        MemoryFileSystem memoryFileSystem = new MemoryFileSystem();
        Location fileLocation = Location.of("memory:///table/pruned_id_mapped.parquet");
        long fileSize = writeIdMappedParquetFile(memoryFileSystem, fileLocation, ROW_COUNT);

        for (DataSize smallFileThreshold : List.of(DataSize.of(8, DataSize.Unit.MEGABYTE), DataSize.ofBytes(1))) {
            CountingFileSystem countingFileSystem = new CountingFileSystem(memoryFileSystem);
            ParquetReaderConfig readerConfig = new ParquetReaderConfig()
                    .setUseBloomFilter(false)
                    .setSmallFileThreshold(smallFileThreshold);
            AtomicLong trackedMemory = new AtomicLong();

            TupleDomain<DeltaLakeColumnHandle> pruningPredicate = TupleDomain.withColumnDomains(
                    ImmutableMap.of(INT_COLUMN, Domain.singleValue(INTEGER, (long) (ROW_COUNT + 100))));

            try (ConnectorPageSource pageSource = createPageSource(
                    countingFileSystem,
                    readerConfig,
                    fileLocation,
                    fileSize,
                    ImmutableList.of(INT_COLUMN, VARCHAR_COLUMN),
                    pruningPredicate,
                    trackedMemory::set)) {
                assertThat(pageSource.getNextSourcePage()).isNull();
            }

            assertThat(trackedMemory.get()).isEqualTo(0);
            assertThat(countingFileSystem.getOpenInputs()).isEqualTo(0);
            assertThat(countingFileSystem.getNewInputCalls()).isEqualTo(1);
            assertThat(countingFileSystem.getReadTailCalls()).isEqualTo(1);
        }
    }

    @Test
    public void testIdColumnMappingClosesDataSourceOnMissingFieldIdFailure()
            throws Exception
    {
        MemoryFileSystem memoryFileSystem = new MemoryFileSystem();
        Location fileLocation = Location.of("memory:///table/invalid_handle.parquet");
        long fileSize = writeIdMappedParquetFile(memoryFileSystem, fileLocation, 10);

        DeltaLakeColumnHandle columnWithoutFieldId = new DeltaLakeColumnHandle("bad_col", INTEGER, OptionalInt.empty(), "bad_col", INTEGER, REGULAR, Optional.empty());

        for (DataSize smallFileThreshold : List.of(DataSize.of(8, DataSize.Unit.MEGABYTE), DataSize.ofBytes(1))) {
            CountingFileSystem countingFileSystem = new CountingFileSystem(memoryFileSystem);
            ParquetReaderConfig readerConfig = new ParquetReaderConfig()
                    .setUseBloomFilter(false)
                    .setSmallFileThreshold(smallFileThreshold);
            AtomicLong trackedMemory = new AtomicLong();

            assertThatThrownBy(() -> createPageSource(
                    countingFileSystem,
                    readerConfig,
                    fileLocation,
                    fileSize,
                    ImmutableList.of(columnWithoutFieldId),
                    TupleDomain.all(),
                    trackedMemory::set))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field ID must exist");

            assertThat(trackedMemory.get()).isEqualTo(0);
            assertThat(countingFileSystem.getOpenInputs()).isEqualTo(0);
        }
    }

    @Test
    public void testIdColumnMappingErrorHandlingAndCleanup()
            throws Exception
    {
        MemoryFileSystem memoryFileSystem = new MemoryFileSystem();
        Location corruptLocation = Location.of("memory:///table/corrupt.parquet");
        byte[] corruptBytes = "not a valid parquet file at all".getBytes(UTF_8);
        try (OutputStream out = memoryFileSystem.newOutputFile(corruptLocation).create()) {
            out.write(corruptBytes);
        }

        for (DataSize smallFileThreshold : List.of(DataSize.of(8, DataSize.Unit.MEGABYTE), DataSize.ofBytes(1))) {
            CountingFileSystem countingFileSystem = new CountingFileSystem(memoryFileSystem);
            ParquetReaderConfig readerConfig = new ParquetReaderConfig()
                    .setUseBloomFilter(false)
                    .setSmallFileThreshold(smallFileThreshold);
            AtomicLong trackedMemory = new AtomicLong();

            assertThatThrownBy(() -> createPageSource(
                    countingFileSystem,
                    readerConfig,
                    corruptLocation,
                    corruptBytes.length,
                    ImmutableList.of(INT_COLUMN),
                    TupleDomain.all(),
                    trackedMemory::set))
                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HIVE_BAD_DATA.toErrorCode()));

            assertThat(trackedMemory.get()).isEqualTo(0);
            assertThat(countingFileSystem.getOpenInputs()).isEqualTo(0);
        }

        Location missingLocation = Location.of("memory:///table/does_not_exist.parquet");
        CountingFileSystem countingFileSystem = new CountingFileSystem(memoryFileSystem);
        ParquetReaderConfig readerConfig = new ParquetReaderConfig().setUseBloomFilter(false);
        AtomicLong trackedMemory = new AtomicLong();

        assertThatThrownBy(() -> createPageSource(
                countingFileSystem,
                readerConfig,
                missingLocation,
                100,
                ImmutableList.of(INT_COLUMN),
                TupleDomain.all(),
                trackedMemory::set))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HIVE_CANNOT_OPEN_SPLIT.toErrorCode()));

        assertThat(trackedMemory.get()).isEqualTo(0);
        assertThat(countingFileSystem.getOpenInputs()).isEqualTo(0);
    }

    private static ConnectorPageSource createPageSource(
            TrinoFileSystem fileSystem,
            ParquetReaderConfig parquetReaderConfig,
            Location fileLocation,
            long fileSize,
            List<DeltaLakeColumnHandle> columns,
            TupleDomain<DeltaLakeColumnHandle> nonPartitionConstraint,
            MemoryContext memoryContext)
    {
        DeltaLakeConfig deltaLakeConfig = new DeltaLakeConfig();
        DeltaLakePageSourceProvider provider = new DeltaLakePageSourceProvider(
                new DefaultDeltaLakeFileSystemFactory(_ -> fileSystem, new NoOpTableCredentialsProvider()),
                new FileFormatDataSourceStats(),
                parquetReaderConfig,
                deltaLakeConfig,
                TESTING_TYPE_MANAGER);

        MetadataEntry metadataEntry = new MetadataEntry(
                "id",
                "name",
                "description",
                new MetadataEntry.Format("parquet", ImmutableMap.of()),
                """
                {
                  "type": "struct",
                  "fields": [
                    {
                      "name": "a_int",
                      "type": "integer",
                      "nullable": true,
                      "metadata": {
                        "delta.columnMapping.id": 1,
                        "delta.columnMapping.physicalName": "col-int-physical"
                      }
                    },
                    {
                      "name": "a_varchar",
                      "type": "string",
                      "nullable": true,
                      "metadata": {
                        "delta.columnMapping.id": 2,
                        "delta.columnMapping.physicalName": "col-varchar-physical"
                      }
                    },
                    {
                      "name": "a_missing",
                      "type": "integer",
                      "nullable": true,
                      "metadata": {
                        "delta.columnMapping.id": 3,
                        "delta.columnMapping.physicalName": "col-missing-physical"
                      }
                    }
                  ]
                }
                """,
                ImmutableList.of(),
                ImmutableMap.of("delta.columnMapping.mode", "id", "delta.columnMapping.maxColumnId", "3"),
                0);

        DeltaLakeTableHandle tableHandle = new DeltaLakeTableHandle(
                "test_schema",
                "test_table",
                MANAGED_TABLE,
                "memory:///table",
                metadataEntry,
                new ProtocolEntry(2, 5, Optional.empty(), Optional.empty()),
                TupleDomain.all(),
                nonPartitionConstraint,
                false,
                Optional.of(Set.copyOf(columns)),
                Optional.empty(),
                0,
                false);

        DeltaLakeSplit split = new DeltaLakeSplit(
                fileLocation.toString(),
                0,
                fileSize,
                fileSize,
                Optional.empty(),
                0,
                Optional.empty(),
                Optional.empty(),
                SplitWeight.standard(),
                TupleDomain.all(),
                ImmutableMap.of());

        TestingConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new DeltaLakeSessionProperties(deltaLakeConfig, parquetReaderConfig, new ParquetWriterConfig()).getSessionProperties())
                .build();

        return provider.createPageSource(
                new HiveTransactionHandle(false),
                session,
                split,
                tableHandle,
                Optional.empty(),
                ImmutableList.copyOf(columns),
                DynamicFilter.EMPTY,
                memoryContext);
    }

    private static long writeIdMappedParquetFile(MemoryFileSystem fileSystem, Location location, int rowCount)
            throws IOException
    {
        MessageType messageType = Types.buildMessage()
                .optional(PrimitiveTypeName.INT32).id(1).named(PHYSICAL_INT_COLUMN)
                .optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(2).named(PHYSICAL_VARCHAR_COLUMN)
                .named("trino_schema");
        Map<List<String>, io.trino.spi.type.Type> primitiveTypes = ImmutableMap.of(
                ImmutableList.of(PHYSICAL_INT_COLUMN), INTEGER,
                ImmutableList.of(PHYSICAL_VARCHAR_COLUMN), VARCHAR);

        TrinoOutputFile outputFile = fileSystem.newOutputFile(location);
        try (ParquetWriter writer = new ParquetWriter(
                outputFile.create(),
                messageType,
                primitiveTypes,
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.of(DateTimeZone.UTC),
                Optional.empty())) {
            BlockBuilder intBuilder = INTEGER.createFixedSizeBlockBuilder(rowCount);
            BlockBuilder varcharBuilder = VARCHAR.createBlockBuilder(null, rowCount);
            for (int i = 0; i < rowCount; i++) {
                INTEGER.writeInt(intBuilder, i);
                VARCHAR.writeString(varcharBuilder, "row-value-padding-" + i);
            }
            writer.write(new Page(intBuilder.build(), varcharBuilder.build()));
        }
        return fileSystem.newInputFile(location).length();
    }

    private static final class CountingFileSystem
            extends ForwardingTrinoFileSystem
    {
        private final AtomicInteger newInputCalls = new AtomicInteger();
        private final AtomicInteger openInputs = new AtomicInteger();
        private final AtomicInteger readTailCalls = new AtomicInteger();
        private final AtomicLong readTailBytes = new AtomicLong();
        private final AtomicInteger readFullyCalls = new AtomicInteger();
        private final AtomicLong readFullyBytes = new AtomicLong();

        public CountingFileSystem(TrinoFileSystem delegate)
        {
            super(delegate);
        }

        public int getNewInputCalls()
        {
            return newInputCalls.get();
        }

        public int getOpenInputs()
        {
            return openInputs.get();
        }

        public int getReadTailCalls()
        {
            return readTailCalls.get();
        }

        public long getReadTailBytes()
        {
            return readTailBytes.get();
        }

        public int getReadFullyCalls()
        {
            return readFullyCalls.get();
        }

        public long getReadFullyBytes()
        {
            return readFullyBytes.get();
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            return new CountingInputFile(super.newInputFile(location));
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length)
        {
            return new CountingInputFile(super.newInputFile(location, length));
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
        {
            return new CountingInputFile(super.newInputFile(location, length, lastModified));
        }

        private final class CountingInputFile
                implements TrinoInputFile
        {
            private final TrinoInputFile delegate;

            private CountingInputFile(TrinoInputFile delegate)
            {
                this.delegate = requireNonNull(delegate, "delegate is null");
            }

            @Override
            public TrinoInput newInput()
                    throws IOException
            {
                TrinoInput input = delegate.newInput();
                newInputCalls.incrementAndGet();
                openInputs.incrementAndGet();
                return new CountingInput(input);
            }

            @Override
            public TrinoInputStream newStream()
                    throws IOException
            {
                return delegate.newStream();
            }

            @Override
            public long length()
                    throws IOException
            {
                return delegate.length();
            }

            @Override
            public Instant lastModified()
                    throws IOException
            {
                return delegate.lastModified();
            }

            @Override
            public boolean exists()
                    throws IOException
            {
                return delegate.exists();
            }

            @Override
            public Location location()
            {
                return delegate.location();
            }
        }

        private final class CountingInput
                implements TrinoInput
        {
            private final TrinoInput delegate;
            private boolean closed;

            private CountingInput(TrinoInput delegate)
            {
                this.delegate = requireNonNull(delegate, "delegate is null");
            }

            @Override
            public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                    throws IOException
            {
                delegate.readFully(position, buffer, bufferOffset, length);
                readFullyCalls.incrementAndGet();
                readFullyBytes.addAndGet(length);
            }

            @Override
            public Slice readFully(long position, int length)
                    throws IOException
            {
                Slice slice = delegate.readFully(position, length);
                readFullyCalls.incrementAndGet();
                readFullyBytes.addAndGet(slice.length());
                return slice;
            }

            @Override
            public int readTail(byte[] buffer, int bufferOffset, int maxLength)
                    throws IOException
            {
                int bytesRead = delegate.readTail(buffer, bufferOffset, maxLength);
                readTailCalls.incrementAndGet();
                readTailBytes.addAndGet(bytesRead);
                return bytesRead;
            }

            @Override
            public Slice readTail(int length)
                    throws IOException
            {
                Slice slice = delegate.readTail(length);
                readTailCalls.incrementAndGet();
                readTailBytes.addAndGet(slice.length());
                return slice;
            }

            @Override
            public Metrics getMetrics()
            {
                return delegate.getMetrics();
            }

            @Override
            public void close()
                    throws IOException
            {
                if (!closed) {
                    closed = true;
                    openInputs.decrementAndGet();
                }
                delegate.close();
            }
        }
    }
}
