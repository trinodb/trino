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
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.trino.plugin.google.sheets.SheetsClient.DEFAULT_RANGE;
import static io.trino.plugin.google.sheets.SheetsErrorCode.SHEETS_INVALID_TABLE_FORMAT;
import static io.trino.plugin.google.sheets.SheetsErrorCode.SHEETS_UNKNOWN_TABLE_ERROR;
import static io.trino.plugin.google.sheets.TestingSheetsHttpTransport.metadataRows;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSheetsClient
{
    private static final String METADATA_SHEET_ID = "metadata-sheet";

    @Test
    public void testGetTableNamesAndLookupsShareCachedMetadataSheet()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        ImmutableMap.Builder<String, String> tableMappings = ImmutableMap.builder();
        for (int i = 0; i < 10; i++) {
            String tableName = "table_" + i;
            String sheetId = "sheet_" + i;
            tableMappings.put(tableName, sheetId);
            transport.setSheetValues(sheetId, ImmutableList.of(
                    ImmutableList.of("id", "value"),
                    ImmutableList.of(String.valueOf(i), "row_" + i)));
        }
        Map<String, String> expectedMappings = tableMappings.buildOrThrow();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(expectedMappings));

        SheetsConfig config = new SheetsConfig()
                .setMetadataSheetId(METADATA_SHEET_ID);
        SheetsClient client = new SheetsClient(config, transport.createSheetsService());

        // 1 HTTP GET for the metadata sheet
        Set<String> tableNames = client.getTableNames();
        assertThat(tableNames).isEqualTo(expectedMappings.keySet());
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);

        // Looking up all 10 tables reuses the cached metadata sheet: 0 extra metadata HTTP GETs (11 -> 1)
        for (Map.Entry<String, String> entry : expectedMappings.entrySet()) {
            assertThat(client.getCachedSheetExpressionForTable(entry.getKey())).isEqualTo(entry.getValue());
        }
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);
        assertThat(transport.totalHttpGetCount()).isEqualTo(1);

        // Reading each table fetches its data sheet once, still with 0 extra metadata HTTP GETs
        for (int i = 0; i < 10; i++) {
            Optional<SheetsTable> table = client.getTable("table_" + i);
            assertThat(table).isPresent();
            assertThat(table.get().values()).containsExactly(ImmutableList.of(String.valueOf(i), "row_" + i));
        }
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);
        assertThat(transport.totalHttpGetCount()).isEqualTo(11);
    }

    @Test
    public void testInsertIntoMetadataSheetInvalidatesTableMappingCache()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of("table_a", "sheet_a")));

        SheetsConfig config = new SheetsConfig()
                .setMetadataSheetId(METADATA_SHEET_ID);
        SheetsClient client = new SheetsClient(config, transport.createSheetsService());

        assertThat(client.getCachedSheetExpressionForTable("table_a")).isEqualTo("sheet_a");
        assertTrinoExceptionThrownBy(() -> client.getCachedSheetExpressionForTable("table_b"))
                .hasErrorCode(SHEETS_UNKNOWN_TABLE_ERROR)
                .hasMessage("Sheet expression not found for table table_b");
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);

        // Update backend metadata sheet and invalidate via insertIntoSheet
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of(
                "table_a", "sheet_a",
                "table_b", "sheet_b")));
        client.insertIntoSheet(METADATA_SHEET_ID, ImmutableList.of(ImmutableList.of("table_b", "sheet_b")));
        assertThat(transport.httpPostCount(METADATA_SHEET_ID)).isEqualTo(1);

        // Next lookup reloads metadata sheet once and immediately sees table_b (no stale secondary cache)
        assertThat(client.getCachedSheetExpressionForTable("table_b")).isEqualTo("sheet_b");
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(2);

        // Subsequent lookups reuse the refreshed mapping without extra GETs
        assertThat(client.getCachedSheetExpressionForTable("table_a")).isEqualTo("sheet_a");
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(2);
    }

    @Test
    public void testMetadataSheetCacheTtlExpiry()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of("table_a", "sheet_a")));

        TestingTicker ticker = new TestingTicker();
        SheetsConfig config = new SheetsConfig()
                .setMetadataSheetId(METADATA_SHEET_ID)
                .setSheetsDataExpireAfterWrite(new Duration(5, TimeUnit.MINUTES));
        SheetsClient client = new SheetsClient(config, transport.createSheetsService(), ticker);

        assertThat(client.getCachedSheetExpressionForTable("table_a")).isEqualTo("sheet_a");
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);

        // Update backing metadata sheet before TTL expires: cached value is still served
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of(
                "table_a", "sheet_a_v2",
                "table_b", "sheet_b")));
        ticker.increment(4, TimeUnit.MINUTES);
        assertThat(client.getCachedSheetExpressionForTable("table_a")).isEqualTo("sheet_a");
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);

        // Once single TTL expires, mapping refreshes immediately (no 2x TTL stacking)
        ticker.increment(2, TimeUnit.MINUTES);
        assertThat(client.getCachedSheetExpressionForTable("table_a")).isEqualTo("sheet_a_v2");
        assertThat(client.getCachedSheetExpressionForTable("table_b")).isEqualTo("sheet_b");
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(2);
    }

    @Test
    public void testUnknownTableDoesNotPolluteCacheOrTriggerExtraRequests()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of("existing_table", "sheet_1")));
        transport.setSheetValues("sheet_1", ImmutableList.of(
                ImmutableList.of("col1"),
                ImmutableList.of("val1")));

        // Small cache size (2 entries: metadata sheet + sheet_1) to prove unknown tables do not evict real entries
        SheetsConfig config = new SheetsConfig()
                .setMetadataSheetId(METADATA_SHEET_ID)
                .setSheetsDataMaxCacheSize(2);
        SheetsClient client = new SheetsClient(config, transport.createSheetsService());

        assertThat(client.getTable("existing_table")).isPresent();
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);
        assertThat(transport.httpGetCount("sheet_1")).isEqualTo(1);

        for (int i = 0; i < 20; i++) {
            String unknownTable = "missing_table_" + i;
            assertTrinoExceptionThrownBy(() -> client.getCachedSheetExpressionForTable(unknownTable))
                    .hasErrorCode(SHEETS_UNKNOWN_TABLE_ERROR)
                    .hasMessage("Sheet expression not found for table " + unknownTable);
        }

        // Neither metadata sheet nor data sheet was evicted or re-fetched
        assertThat(client.getTable("existing_table")).isPresent();
        assertThat(transport.httpGetCount(METADATA_SHEET_ID)).isEqualTo(1);
        assertThat(transport.httpGetCount("sheet_1")).isEqualTo(1);
        assertThat(transport.totalHttpGetCount()).isEqualTo(2);
    }

    @Test
    public void testEmptySheetReturnsOptionalEmptyAndPreservesErrors()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues(METADATA_SHEET_ID, metadataRows(ImmutableMap.of(
                "empty_table", "empty_sheet",
                "null_values_table", "null_values_sheet",
                "missing_backend_table", "missing_sheet")));
        transport.setEmptyValues("empty_sheet");
        transport.setRawResponse("null_values_sheet", 200, "{\"range\":\"Sheet1!A1:Z10\"}");

        SheetsConfig config = new SheetsConfig()
                .setMetadataSheetId(METADATA_SHEET_ID);
        SheetsClient client = new SheetsClient(config, transport.createSheetsService());

        assertThat(client.getTable("empty_table")).isEmpty();

        assertTrinoExceptionThrownBy(() -> client.getTable("null_values_table"))
                .hasErrorCode(SHEETS_INVALID_TABLE_FORMAT)
                .hasMessage("No non-empty cells found in sheet: null_values_sheet");

        assertTrinoExceptionThrownBy(() -> client.getTable("missing_backend_table"))
                .hasErrorCode(SHEETS_UNKNOWN_TABLE_ERROR)
                .hasMessage("Failed reading data from sheet: missing_sheet");
    }

    @Test
    public void testWithoutMetadataSheetId()
    {
        TestingSheetsHttpTransport transport = new TestingSheetsHttpTransport();
        transport.setSheetValues("direct_sheet", ImmutableList.of(
                ImmutableList.of("a", "b"),
                ImmutableList.of("1", "2")));

        SheetsClient client = new SheetsClient(new SheetsConfig(), transport.createSheetsService());

        assertThat(client.getTableNames()).isEmpty();
        assertTrinoExceptionThrownBy(() -> client.getCachedSheetExpressionForTable("any_table"))
                .hasErrorCode(SHEETS_UNKNOWN_TABLE_ERROR)
                .hasMessage("Sheet expression not found for table any_table");
        assertThat(transport.totalHttpGetCount()).isEqualTo(0);

        Optional<SheetsTable> directTable = client.getTable(new SheetsSheetTableHandle("direct_sheet", DEFAULT_RANGE));
        assertThat(directTable).isPresent();
        assertThat(directTable.get().values()).containsExactly(ImmutableList.of("1", "2"));
        assertThat(transport.httpGetCount("direct_sheet")).isEqualTo(1);
    }
}
