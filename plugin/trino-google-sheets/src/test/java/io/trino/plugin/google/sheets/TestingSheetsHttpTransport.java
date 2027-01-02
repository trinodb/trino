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

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.json.JsonFactory;
import com.google.api.client.json.jackson2.JacksonFactory;
import com.google.api.services.sheets.v4.Sheets;
import com.google.api.services.sheets.v4.model.ValueRange;
import com.google.common.collect.ImmutableList;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Preconditions.checkArgument;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

final class TestingSheetsHttpTransport
        extends HttpTransport
{
    private static final JsonFactory JSON_FACTORY = JacksonFactory.getDefaultInstance();
    private static final String SPREADSHEETS_PATH_PREFIX = "/v4/spreadsheets/";
    private static final String VALUES_PATH_SEGMENT = "/values/";

    private final Map<String, StubResponse> getResponses = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> getCountsBySheetId = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> postCountsBySheetId = new ConcurrentHashMap<>();
    private final AtomicInteger totalGetCount = new AtomicInteger();

    public void setSheetValues(String spreadsheetId, List<List<Object>> values)
    {
        try {
            String json = JSON_FACTORY.toString(new ValueRange().setValues(values));
            setRawResponse(spreadsheetId, 200, json);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public void setEmptyValues(String spreadsheetId)
    {
        setRawResponse(spreadsheetId, 200, "{\"values\":[]}");
    }

    public void setRawResponse(String spreadsheetId, int statusCode, String jsonBody)
    {
        requireNonNull(spreadsheetId, "spreadsheetId is null");
        requireNonNull(jsonBody, "jsonBody is null");
        getResponses.put(spreadsheetId, new StubResponse(statusCode, jsonBody));
    }

    public int httpGetCount(String spreadsheetId)
    {
        AtomicInteger count = getCountsBySheetId.get(spreadsheetId);
        return count == null ? 0 : count.get();
    }

    public int totalHttpGetCount()
    {
        return totalGetCount.get();
    }

    public int httpPostCount(String spreadsheetId)
    {
        AtomicInteger count = postCountsBySheetId.get(spreadsheetId);
        return count == null ? 0 : count.get();
    }

    public Sheets createSheetsService()
    {
        return new Sheets.Builder(this, JSON_FACTORY, null)
                .setApplicationName("trino-google-sheets-test")
                .build();
    }

    @Override
    protected LowLevelHttpRequest buildRequest(String method, String url)
    {
        String spreadsheetId = extractSpreadsheetId(url);
        return new LowLevelHttpRequest()
        {
            @Override
            public void addHeader(String name, String value) {}

            @Override
            public LowLevelHttpResponse execute()
            {
                if ("GET".equals(method)) {
                    totalGetCount.incrementAndGet();
                    getCountsBySheetId.computeIfAbsent(spreadsheetId, _ -> new AtomicInteger()).incrementAndGet();
                    StubResponse response = getResponses.getOrDefault(
                            spreadsheetId,
                            new StubResponse(404, "{\"error\":{\"code\":404,\"message\":\"Not found: " + spreadsheetId + "\"}}"));
                    return new StubLowLevelHttpResponse(response.statusCode(), response.body());
                }
                if ("POST".equals(method)) {
                    postCountsBySheetId.computeIfAbsent(spreadsheetId, _ -> new AtomicInteger()).incrementAndGet();
                    return new StubLowLevelHttpResponse(200, "{\"spreadsheetId\":\"" + spreadsheetId + "\"}");
                }
                throw new UnsupportedOperationException("Unexpected HTTP method: " + method + " for URL: " + url);
            }
        };
    }

    private static String extractSpreadsheetId(String url)
    {
        int start = url.indexOf(SPREADSHEETS_PATH_PREFIX);
        checkArgument(start >= 0, "Unexpected Sheets URL: %s", url);
        int idStart = start + SPREADSHEETS_PATH_PREFIX.length();
        int idEnd = url.indexOf(VALUES_PATH_SEGMENT, idStart);
        checkArgument(idEnd > idStart, "Unexpected Sheets values URL: %s", url);
        return url.substring(idStart, idEnd);
    }

    public static List<List<Object>> metadataRows(Map<String, String> tableToSheet)
    {
        ImmutableList.Builder<List<Object>> rows = ImmutableList.builder();
        rows.add(ImmutableList.of("Table Name", "Sheet ID"));
        tableToSheet.forEach((tableName, sheetExpression) -> rows.add(ImmutableList.of(tableName, sheetExpression)));
        return rows.build();
    }

    private record StubResponse(int statusCode, String body) {}

    private static final class StubLowLevelHttpResponse
            extends LowLevelHttpResponse
    {
        private final int statusCode;
        private final byte[] content;

        private StubLowLevelHttpResponse(int statusCode, String body)
        {
            this.statusCode = statusCode;
            this.content = body.getBytes(UTF_8);
        }

        @Override
        public InputStream getContent()
        {
            return new ByteArrayInputStream(content);
        }

        @Override
        public String getContentEncoding()
        {
            return null;
        }

        @Override
        public long getContentLength()
        {
            return content.length;
        }

        @Override
        public String getContentType()
        {
            return "application/json; charset=UTF-8";
        }

        @Override
        public String getStatusLine()
        {
            return "HTTP/1.1 " + statusCode;
        }

        @Override
        public int getStatusCode()
        {
            return statusCode;
        }

        @Override
        public String getReasonPhrase()
        {
            return statusCode == 200 ? "OK" : "Error";
        }

        @Override
        public int getHeaderCount()
        {
            return 0;
        }

        @Override
        public String getHeaderName(int index)
        {
            throw new IndexOutOfBoundsException(index);
        }

        @Override
        public String getHeaderValue(int index)
        {
            throw new IndexOutOfBoundsException(index);
        }
    }
}
