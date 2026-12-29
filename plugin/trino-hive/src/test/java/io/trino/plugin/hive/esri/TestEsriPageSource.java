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
package io.trino.plugin.hive.esri;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.hive.formats.esri.EsriDeserializer;
import io.trino.hive.formats.esri.EsriReader;
import io.trino.hive.formats.line.Column;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.Schema;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.hive.formats.HiveClassNames.ESRI_INPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.ESRI_SERDE_CLASS;
import static io.trino.hive.formats.esri.EsriDeserializer.Format.ESRI;
import static io.trino.hive.thrift.metastore.hive_metastoreConstants.FILE_INPUT_FORMAT;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestEsriPageSource
{
    private static final int ROW_COUNT = 1000;
    private static final List<HiveColumnHandle> COLUMNS = ImmutableList.of(createBaseColumn("id", 0, HIVE_LONG, BIGINT, REGULAR, Optional.empty()));

    @Test
    void testReportsMemoryUsageToMemoryContext()
            throws IOException
    {
        List<Long> reportedBytes = new ArrayList<>();
        ConnectorPageSource pageSource = createPageSource(reportedBytes::add);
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
        TrinoException memoryLimitExceeded = new TrinoException(EXCEEDED_LOCAL_MEMORY_LIMIT, "Exceeded memory limit");
        MemoryContext failingMemoryContext = _ -> {
            throw memoryLimitExceeded;
        };

        EsriReader esriReader = new EsriReader(new ByteArrayInputStream(createEsriJson().getBytes(UTF_8)), new EsriDeserializer(ImmutableList.of(new Column("id", BIGINT, 0)), ESRI));
        assertThatThrownBy(() -> new EsriPageSource(esriReader, COLUMNS, Location.of("memory:///test.json"), failingMemoryContext))
                .isSameAs(memoryLimitExceeded);
        // the reader was opened before the reservation failed, so it must be closed
        assertThat(esriReader.isClosed()).isTrue();

        // the failure must not be reported as a failure to open the split
        assertThatThrownBy(() -> createPageSource(failingMemoryContext))
                .isSameAs(memoryLimitExceeded);
    }

    private static ConnectorPageSource createPageSource(MemoryContext memoryContext)
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = Location.of("memory:///test.json");
        byte[] data = createEsriJson().getBytes(UTF_8);
        fileSystemFactory.create(SESSION).newOutputFile(location).createOrOverwrite(data);

        return new EsriPageSourceFactory(fileSystemFactory).createPageSource(
                        SESSION,
                        location,
                        0,
                        data.length,
                        data.length,
                        0,
                        new Schema(ESRI_SERDE_CLASS, false, ImmutableMap.of(FILE_INPUT_FORMAT, ESRI_INPUT_FORMAT_CLASS)),
                        COLUMNS,
                        TupleDomain.all(),
                        Optional.empty(),
                        NO_ACID_TRANSACTION,
                        memoryContext)
                .orElseThrow();
    }

    private static String createEsriJson()
    {
        StringBuilder json = new StringBuilder("{\"features\": [");
        for (int row = 0; row < ROW_COUNT; row++) {
            if (row > 0) {
                json.append(',');
            }
            json.append("{\"attributes\": {\"id\": ").append(row).append("}, \"geometry\": {\"x\": 10, \"y\": 20}}");
        }
        return json.append("]}").toString();
    }
}
