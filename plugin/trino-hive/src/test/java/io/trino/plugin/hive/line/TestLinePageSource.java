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
package io.trino.plugin.hive.line;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.filesystem.memory.MemoryInputFile;
import io.trino.hive.formats.line.LineReader;
import io.trino.hive.formats.line.LineReaderFactory;
import io.trino.hive.formats.line.text.TextLineReaderFactory;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.Schema;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.hive.formats.HiveClassNames.LAZY_SIMPLE_SERDE_CLASS;
import static io.trino.hive.formats.HiveClassNames.TEXT_INPUT_FORMAT_CLASS;
import static io.trino.hive.formats.line.LineDeserializer.EMPTY_LINE_DESERIALIZER;
import static io.trino.hive.thrift.metastore.hive_metastoreConstants.FILE_INPUT_FORMAT;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.util.SerdeConstants.LIST_COLUMNS;
import static io.trino.plugin.hive.util.SerdeConstants.LIST_COLUMN_TYPES;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestLinePageSource
{
    private static final int ROW_COUNT = 100_000;

    @Test
    void testReportsMemoryUsageToMemoryContext()
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = Location.of("memory:///test.txt");
        StringBuilder text = new StringBuilder();
        for (int row = 0; row < ROW_COUNT; row++) {
            text.append("value ").append(row).append('\n');
        }
        byte[] data = text.toString().getBytes(UTF_8);
        fileSystemFactory.create(SESSION).newOutputFile(location).createOrOverwrite(data);

        List<Long> reportedBytes = new ArrayList<>();
        ConnectorPageSource pageSource = new SimpleTextFilePageSourceFactory(fileSystemFactory, new HiveConfig()).createPageSource(
                        SESSION,
                        location,
                        0,
                        data.length,
                        data.length,
                        0,
                        new Schema(LAZY_SIMPLE_SERDE_CLASS, false, ImmutableMap.of(
                                FILE_INPUT_FORMAT, TEXT_INPUT_FORMAT_CLASS,
                                LIST_COLUMNS, "value",
                                LIST_COLUMN_TYPES, "string")),
                        ImmutableList.of(createBaseColumn("value", 0, HIVE_STRING, VARCHAR, REGULAR, Optional.empty())),
                        TupleDomain.all(),
                        Optional.empty(),
                        NO_ACID_TRANSACTION,
                        reportedBytes::add)
                .orElseThrow();
        int pages = 0;
        try (pageSource) {
            assertThat(reportedBytes).hasSize(1);
            assertThat(reportedBytes.getLast()).isPositive();
            // the memory must not be accounted for again when getMemoryUsage is polled
            assertThat(pageSource.getMemoryUsage()).isZero();

            int positions = 0;
            while (!pageSource.isFinished()) {
                SourcePage page = pageSource.getNextSourcePage();
                if (page != null) {
                    positions += page.getPositionCount();
                    pages++;
                }
            }
            assertThat(positions).isEqualTo(ROW_COUNT);
            assertThat(pages).isGreaterThan(1);
            assertThat(reportedBytes).hasSize(pages + 1);
            assertThat(reportedBytes.getLast()).isPositive();
        }
        // the page builder is still retained after close, so its reservation is released by the context's owner
        assertThat(reportedBytes).hasSize(pages + 1);
    }

    @Test
    void testMemoryLimitExceededOnCreation()
            throws IOException
    {
        Location location = Location.of("memory:///test.txt");
        LineReaderFactory lineReaderFactory = new TextLineReaderFactory(1024, 1024, 1024);
        LineReader lineReader = lineReaderFactory.createLineReader(new MemoryInputFile(location, utf8Slice("value\n")), 0, 6, 0, 0);
        TrinoException memoryLimitExceeded = new TrinoException(EXCEEDED_LOCAL_MEMORY_LIMIT, "Exceeded memory limit");

        assertThatThrownBy(() -> new LinePageSource(lineReader, EMPTY_LINE_DESERIALIZER, lineReaderFactory.createLineBuffer(), location, 0, _ -> {
            throw memoryLimitExceeded;
        }))
                .isSameAs(memoryLimitExceeded);
        // the reader was opened before the reservation failed, so it must be closed
        assertThat(lineReader.isClosed()).isTrue();
    }
}
