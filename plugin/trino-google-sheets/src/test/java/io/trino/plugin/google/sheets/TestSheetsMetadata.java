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
package io.trino.plugin.google.sheets;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.plugin.google.sheets.TestingSheetsHttpTransport.metadataRows;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSheetsMetadata
{
    private static final String METADATA_SHEET_ID = "metadata-sheet";

    @Test
    public void testStreamRelationColumnsAppliesFilterBeforeFetchingDataSheets()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        ImmutableMap.Builder<String, String> tableMappings = ImmutableMap.builder();
        for (int i = 0; i < 10; i++) {
            String tableName = "table_" + i;
            String sheetId = "sheet_" + i;
            tableMappings.put(tableName, sheetId);
            transport.setSheetValues(sheetId, ImmutableList.of(
                    ImmutableList.of("col_a_" + i, "col_b_" + i),
                    ImmutableList.of("v1", "v2")));
        }
        Map<String, String> mappings = tableMappings.buildOrThrow();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(mappings));

        SheetsMetadata metadata = createMetadata(transport);
        SchemaTableName selectedTable = new SchemaTableName("default", "table_3");
        AtomicInteger filterInvocations = new AtomicInteger();

        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of("default"),
                tables -> {
                    filterInvocations.incrementAndGet();
                    assertThat(tables).hasSize(10);
                    return ImmutableSet.of(selectedTable);
                }));

        assertThat(filterInvocations.get()).isEqualTo(1);
        assertThat(columns).hasSize(1);
        RelationColumnsMetadata relationColumns = columns.getFirst();
        assertThat(relationColumns.name()).isEqualTo(selectedTable);
        assertThat(relationColumns.tableColumns()).contains(ImmutableList.of(
                new ColumnMetadata("col_a_3", VarcharType.VARCHAR),
                new ColumnMetadata("col_b_3", VarcharType.VARCHAR)));

        // Total HTTP GETs: 1 metadata sheet + 1 selected data sheet = 2 (down from 21: 11 metadata + 10 data)
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);
        assertThat(transport.httpGetCount("sheet_3")).isEqualTo(1);
        for (int i = 0; i < 10; i++) {
            if (i != 3) {
                assertThat(transport.httpGetCount("sheet_" + i)).isEqualTo(0);
            }
        }
        assertThat(transport.totalHttpGetCount()).isEqualTo(2);
    }

    @Test
    public void testStreamRelationColumnsWithEmptyFilterFetchesNoDataSheets()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of(
                "table_1", "sheet_1",
                "table_2", "sheet_2")));
        transport.setSheetValues("sheet_1", ImmutableList.of(ImmutableList.of("c1")));
        transport.setSheetValues("sheet_2", ImmutableList.of(ImmutableList.of("c2")));

        SheetsMetadata metadata = createMetadata(transport);
        AtomicInteger filterInvocations = new AtomicInteger();

        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.empty(),
                tables -> {
                    filterInvocations.incrementAndGet();
                    assertThat(tables).containsExactlyInAnyOrder(
                            new SchemaTableName("default", "table_1"),
                            new SchemaTableName("default", "table_2"));
                    return ImmutableSet.of();
                }));

        assertThat(filterInvocations.get()).isEqualTo(1);
        assertThat(columns).isEmpty();
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);
        assertThat(transport.httpGetCount("sheet_1")).isEqualTo(0);
        assertThat(transport.httpGetCount("sheet_2")).isEqualTo(0);
        assertThat(transport.totalHttpGetCount()).isEqualTo(1);
    }

    @Test
    public void testStreamRelationColumnsWithNonExistentSchemaInvokesFilterWithNoHttpGets()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of("table_1", "sheet_1")));

        SheetsMetadata metadata = createMetadata(transport);
        AtomicInteger filterInvocations = new AtomicInteger();

        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of("nonexistent_schema"),
                tables -> {
                    filterInvocations.incrementAndGet();
                    assertThat(tables).isEmpty();
                    return tables;
                }));

        assertThat(filterInvocations.get()).isEqualTo(1);
        assertThat(columns).isEmpty();
        assertThat(transport.totalHttpGetCount()).isEqualTo(0);
    }

    @Test
    public void testStreamRelationColumnsSkipsEmptyTables()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of(
                "empty_table", "empty_sheet",
                "populated_table", "populated_sheet")));
        transport.setEmptyValues("empty_sheet");
        transport.setSheetValues("populated_sheet", ImmutableList.of(
                ImmutableList.of("name"),
                ImmutableList.of("alice")));

        SheetsMetadata metadata = createMetadata(transport);

        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of("default"),
                Set::copyOf));

        assertThat(columns).hasSize(1);
        assertThat(columns.getFirst().name()).isEqualTo(new SchemaTableName("default", "populated_table"));
        assertThat(columns.getFirst().tableColumns()).contains(ImmutableList.of(new ColumnMetadata("name", VarcharType.VARCHAR)));
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);
        assertThat(transport.totalHttpGetCount()).isEqualTo(3);
    }

    private static SheetsMetadata createMetadata(TestingSheetsHttpTransport transport)
    {
        SheetsConfig config = new SheetsConfig()
                .setMetadataSheetId(METADATA_SHEET_ID);
        SheetsClient client = new SheetsClient(config, transport.createSheetsService());
        return new SheetsMetadata(client);
    }
}
