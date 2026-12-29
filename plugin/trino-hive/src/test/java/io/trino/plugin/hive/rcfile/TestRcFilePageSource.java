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
package io.trino.plugin.hive.rcfile;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.filesystem.memory.MemoryInputFile;
import io.trino.hive.formats.encodings.binary.BinaryColumnEncodingFactory;
import io.trino.hive.formats.rcfile.RcFileReader;
import io.trino.hive.formats.rcfile.RcFileWriter;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.Schema;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.hive.formats.HiveClassNames.LAZY_BINARY_COLUMNAR_SERDE_CLASS;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.connector.MemoryContext.NO_LIMIT;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestRcFilePageSource
{
    private static final int ROW_COUNT = 100;
    private static final long GUESSED_MEMORY_USAGE = DataSize.of(16, MEGABYTE).toBytes();
    private static final BinaryColumnEncodingFactory ENCODING = new BinaryColumnEncodingFactory(DateTimeZone.UTC);
    private static final List<HiveColumnHandle> COLUMNS = ImmutableList.of(
            HiveColumnHandle.createBaseColumn("columna", 0, HIVE_LONG, BIGINT, REGULAR, Optional.empty()),
            HiveColumnHandle.createBaseColumn("columnb", 1, HIVE_LONG, BIGINT, REGULAR, Optional.empty()));

    @Test
    void testSelectPositionsOnLoadedBlocks(@TempDir Path tempDir)
            throws Exception
    {
        try (RcFilePageSource pageSource = createPageSource(tempDir.resolve("test.rc").toFile())) {
            SourcePage page = pageSource.getNextSourcePage();
            assertThat(page.getPositionCount()).isEqualTo(ROW_COUNT);

            page.selectPositions(new int[] {1, 3, 5, 7}, 0, 4);
            assertThat(blockValues(page.getBlock(0))).containsExactly(1L, 3L, 5L, 7L);

            // select again with positions relative to the previous selection
            page.selectPositions(new int[] {1, 2}, 0, 2);
            assertThat(page.getPositionCount()).isEqualTo(2);
            assertThat(page.getSizeInBytes()).isEqualTo(page.getBlock(0).getSizeInBytes());
            // columnA was loaded before the second selection, columnB is loaded after it
            assertThat(blockValues(page.getBlock(0))).containsExactly(3L, 5L);
            assertThat(blockValues(page.getBlock(1))).containsExactly(30L, 50L);
        }
    }

    @Test
    void testSelectPositionsValidatesSelectedPositions(@TempDir Path tempDir)
            throws Exception
    {
        try (RcFilePageSource pageSource = createPageSource(tempDir.resolve("test.rc").toFile())) {
            SourcePage page = pageSource.getNextSourcePage();
            assertThatThrownBy(() -> page.selectPositions(new int[] {page.getPositionCount()}, 0, 1))
                    .isInstanceOf(IndexOutOfBoundsException.class);

            // only the selected positions, not the offset, must be within the page's position count
            int[] positions = new int[ROW_COUNT * 2];
            positions[150] = 10;
            positions[151] = 20;
            page.selectPositions(positions, 150, 2);
            assertThat(blockValues(page.getBlock(0))).containsExactly(10L, 20L);
            assertThat(blockValues(page.getBlock(1))).containsExactly(100L, 200L);
        }
    }

    @Test
    void testReportsMemoryUsageToMemoryContext()
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = Location.of("memory:///test.rc");
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        writeRcFile(output);
        byte[] data = output.toByteArray();
        fileSystemFactory.create(SESSION).newOutputFile(location).createOrOverwrite(data);

        AtomicLong reportedBytes = new AtomicLong(-1);
        ConnectorPageSource pageSource = new RcFilePageSourceFactory(fileSystemFactory, new HiveConfig()).createPageSource(
                        SESSION,
                        location,
                        0,
                        data.length,
                        data.length,
                        0,
                        new Schema(LAZY_BINARY_COLUMNAR_SERDE_CLASS, false, ImmutableMap.of()),
                        COLUMNS,
                        TupleDomain.all(),
                        Optional.empty(),
                        NO_ACID_TRANSACTION,
                        reportedBytes::set)
                .orElseThrow();
        try (pageSource) {
            assertThat(reportedBytes).hasValue(GUESSED_MEMORY_USAGE);
            // the memory must not be accounted for again when getMemoryUsage is polled
            assertThat(pageSource.getMemoryUsage()).isZero();

            SourcePage page = pageSource.getNextSourcePage();
            assertThat(page.getPositionCount()).isEqualTo(ROW_COUNT);
            assertThat(reportedBytes).hasValue(GUESSED_MEMORY_USAGE);

            // the reader is closed after the last page, which releases its memory
            assertThat(pageSource.getNextSourcePage()).isNull();
            assertThat(pageSource.isFinished()).isTrue();
            assertThat(reportedBytes).hasValue(0);
        }
        assertThat(reportedBytes).hasValue(0);
    }

    @Test
    void testMemoryLimitExceededOnCreation()
            throws IOException
    {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        writeRcFile(output);
        RcFileReader reader = new RcFileReader(
                new MemoryInputFile(Location.of("memory:///test.rc"), wrappedBuffer(output.toByteArray())),
                ENCODING,
                ImmutableMap.of(0, BIGINT, 1, BIGINT),
                0,
                output.size());
        TrinoException memoryLimitExceeded = new TrinoException(EXCEEDED_LOCAL_MEMORY_LIMIT, "Exceeded memory limit");

        assertThatThrownBy(() -> new RcFilePageSource(reader, COLUMNS, _ -> {
            throw memoryLimitExceeded;
        }))
                .isSameAs(memoryLimitExceeded);
        // the reader was opened before the reservation failed, so it must be closed
        assertThat(reader.advance()).isEqualTo(-1);
    }

    // columnA has row number values, columnB has row number * 10
    private static RcFilePageSource createPageSource(File file)
            throws IOException
    {
        try (FileOutputStream outputStream = new FileOutputStream(file)) {
            writeRcFile(outputStream);
        }

        RcFileReader reader = new RcFileReader(
                new LocalInputFile(file),
                ENCODING,
                ImmutableMap.of(0, BIGINT, 1, BIGINT),
                0,
                file.length());
        return new RcFilePageSource(reader, COLUMNS, NO_LIMIT);
    }

    private static void writeRcFile(OutputStream outputStream)
            throws IOException
    {
        BlockBuilder columnA = BIGINT.createFixedSizeBlockBuilder(ROW_COUNT);
        BlockBuilder columnB = BIGINT.createFixedSizeBlockBuilder(ROW_COUNT);
        for (int i = 0; i < ROW_COUNT; i++) {
            BIGINT.writeLong(columnA, i);
            BIGINT.writeLong(columnB, i * 10L);
        }
        RcFileWriter writer = new RcFileWriter(
                outputStream,
                ImmutableList.of(BIGINT, BIGINT),
                ENCODING,
                Optional.empty(),
                ImmutableMap.of(),
                true);
        writer.write(new Page(ROW_COUNT, columnA.build(), columnB.build()));
        writer.close();
    }

    private static List<Long> blockValues(Block block)
    {
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        for (int position = 0; position < block.getPositionCount(); position++) {
            values.add(BIGINT.getLong(block, position));
        }
        return values.build();
    }
}
