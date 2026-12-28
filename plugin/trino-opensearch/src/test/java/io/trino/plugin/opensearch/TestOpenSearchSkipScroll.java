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
package io.trino.plugin.opensearch;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.airlift.json.JsonMapperProvider;
import io.trino.plugin.opensearch.client.IndexMetadata;
import io.trino.plugin.opensearch.client.OpenSearchClient;
import io.trino.plugin.opensearch.decoders.VarcharDecoder;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;
import org.opensearch.index.query.QueryBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestOpenSearchSkipScroll
{
    private static final int SCROLL_SIZE = 1000;
    private static final String TEST_INDEX = "test_index";
    private static final String TEST_SCROLL_ID = "test-scroll-id";
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();
    private static final OpenSearchColumnHandle NAME_COLUMN = new OpenSearchColumnHandle(
            ImmutableList.of("name"),
            VARCHAR,
            new IndexMetadata.PrimitiveType("keyword"),
            new VarcharDecoder.Descriptor("name"),
            true);

    @Test
    public void testLimitLessThanScrollSizeWithZeroHits()
            throws IOException
    {
        assertSingleSearchWithoutScroll(OptionalLong.of(10), 10, 0);
    }

    @Test
    public void testLimitLessThanScrollSizeWithPartialHits()
            throws IOException
    {
        assertSingleSearchWithoutScroll(OptionalLong.of(10), 10, 5);
    }

    @Test
    public void testLimitLessThanScrollSizeWithFullHits()
            throws IOException
    {
        assertSingleSearchWithoutScroll(OptionalLong.of(10), 10, 10);
    }

    @Test
    public void testLimitEqualsScrollSize()
            throws IOException
    {
        assertSingleSearchWithoutScroll(OptionalLong.of(SCROLL_SIZE), SCROLL_SIZE, SCROLL_SIZE);
    }

    @Test
    public void testLimitEqualsScrollSizeWithPartialHits()
            throws IOException
    {
        assertSingleSearchWithoutScroll(OptionalLong.of(SCROLL_SIZE), SCROLL_SIZE, 25);
    }

    @Test
    public void testLimitZero()
            throws IOException
    {
        assertSingleSearchWithoutScroll(OptionalLong.of(0), 0, 0);
    }

    @Test
    public void testLimitGreaterThanScrollSizeUsesScroll()
            throws IOException
    {
        List<String> page1 = valuesRange(0, SCROLL_SIZE);
        List<String> page2 = valuesRange(SCROLL_SIZE, SCROLL_SIZE + 5);
        List<String> expectedRows = valuesRange(0, SCROLL_SIZE + 1);

        try (RecordingOpenSearchServer server = new RecordingOpenSearchServer(ImmutableList.of(page1, page2))) {
            OpenSearchClient client = createClient(server);
            try {
                List<String> actualRows = scanIndex(client, OptionalLong.of(SCROLL_SIZE + 1));
                assertThat(actualRows).containsExactlyElementsOf(expectedRows);
            }
            finally {
                client.close();
            }

            List<RecordedRequest> requests = server.requests();
            assertThat(requests).hasSize(3);

            RecordedRequest searchRequest = requests.get(0);
            assertThat(searchRequest.path()).isEqualTo("/" + TEST_INDEX + "/_search");
            assertThat(hasScrollQueryParam(searchRequest.query())).isTrue();
            assertThat(parseSize(searchRequest.body())).isEqualTo(SCROLL_SIZE);

            RecordedRequest nextPageRequest = requests.get(1);
            assertThat(nextPageRequest.method()).isEqualTo("POST");
            assertThat(nextPageRequest.path()).isEqualTo("/_search/scroll");

            RecordedRequest clearScrollRequest = requests.get(2);
            assertThat(clearScrollRequest.method()).isEqualTo("DELETE");
            assertThat(clearScrollRequest.path()).isEqualTo("/_search/scroll");
        }
    }

    @Test
    public void testUnlimitedScanUsesScroll()
            throws IOException
    {
        List<String> page1 = valuesRange(0, SCROLL_SIZE);
        List<String> page2 = valuesRange(SCROLL_SIZE, SCROLL_SIZE + 3);
        List<String> expectedRows = valuesRange(0, SCROLL_SIZE + 3);

        try (RecordingOpenSearchServer server = new RecordingOpenSearchServer(ImmutableList.of(page1, page2, ImmutableList.of()))) {
            OpenSearchClient client = createClient(server);
            try {
                List<String> actualRows = scanIndex(client, OptionalLong.empty());
                assertThat(actualRows).containsExactlyElementsOf(expectedRows);
            }
            finally {
                client.close();
            }

            List<RecordedRequest> requests = server.requests();
            assertThat(requests).hasSize(4);

            RecordedRequest searchRequest = requests.get(0);
            assertThat(searchRequest.path()).isEqualTo("/" + TEST_INDEX + "/_search");
            assertThat(hasScrollQueryParam(searchRequest.query())).isTrue();
            assertThat(parseSize(searchRequest.body())).isEqualTo(SCROLL_SIZE);

            assertThat(requests.get(1).method()).isEqualTo("POST");
            assertThat(requests.get(1).path()).isEqualTo("/_search/scroll");

            assertThat(requests.get(2).method()).isEqualTo("POST");
            assertThat(requests.get(2).path()).isEqualTo("/_search/scroll");

            assertThat(requests.get(3).method()).isEqualTo("DELETE");
            assertThat(requests.get(3).path()).isEqualTo("/_search/scroll");
        }
    }

    @Test
    public void testNegativeLimitRejected()
            throws IOException
    {
        try (RecordingOpenSearchServer server = new RecordingOpenSearchServer(ImmutableList.of())) {
            OpenSearchClient client = createClient(server);
            try {
                assertThatThrownBy(() -> client.beginSearch(
                        TEST_INDEX,
                        0,
                        QueryBuilders.matchAllQuery(),
                        Optional.of(ImmutableList.of("name")),
                        ImmutableList.of(),
                        Optional.of("_doc"),
                        OptionalLong.of(-1)))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("limit must be non-negative");
            }
            finally {
                client.close();
            }

            assertThat(server.requests()).isEmpty();
        }
    }

    private static void assertSingleSearchWithoutScroll(OptionalLong limit, int expectedSize, int hitCount)
            throws IOException
    {
        List<String> expectedRows = valuesRange(0, hitCount);

        try (RecordingOpenSearchServer server = new RecordingOpenSearchServer(ImmutableList.of(expectedRows))) {
            OpenSearchClient client = createClient(server);
            try {
                List<String> actualRows = scanIndex(client, limit);
                assertThat(actualRows).containsExactlyElementsOf(expectedRows);
            }
            finally {
                client.close();
            }

            List<RecordedRequest> requests = server.requests();
            assertThat(requests).hasSize(1);

            RecordedRequest searchRequest = requests.getFirst();
            assertThat(searchRequest.path()).isEqualTo("/" + TEST_INDEX + "/_search");
            assertThat(hasScrollQueryParam(searchRequest.query())).isFalse();
            assertThat(parseSize(searchRequest.body())).isEqualTo(expectedSize);
            assertThat(requests)
                    .noneMatch(request -> request.path().equals("/_search/scroll"));
        }
    }

    private static OpenSearchClient createClient(RecordingOpenSearchServer server)
    {
        OpenSearchConfig config = new OpenSearchConfig()
                .setHosts(ImmutableList.of(server.host()))
                .setPort(server.port())
                .setScrollSize(SCROLL_SIZE);
        return new OpenSearchClient(config, Optional.empty(), Optional.empty());
    }

    private static List<String> scanIndex(OpenSearchClient client, OptionalLong limit)
    {
        OpenSearchTableHandle table = new OpenSearchTableHandle(
                OpenSearchTableHandle.Type.SCAN,
                "default",
                TEST_INDEX,
                TupleDomain.all(),
                ImmutableMap.of(),
                Optional.empty(),
                limit,
                ImmutableSet.of(NAME_COLUMN));
        OpenSearchSplit split = new OpenSearchSplit(TEST_INDEX, 0, Optional.empty());

        ImmutableList.Builder<String> values = ImmutableList.builder();
        try (ScanQueryPageSource pageSource = new ScanQueryPageSource(
                client,
                TESTING_TYPE_MANAGER,
                table,
                split,
                ImmutableList.of(NAME_COLUMN))) {
            while (!pageSource.isFinished()) {
                SourcePage page = pageSource.getNextSourcePage();
                if (page == null) {
                    continue;
                }
                Block block = page.getBlock(0);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    values.add(VARCHAR.getSlice(block, position).toStringUtf8());
                }
            }
        }
        return values.build();
    }

    private static List<String> valuesRange(int startInclusive, int endExclusive)
    {
        return IntStream.range(startInclusive, endExclusive)
                .mapToObj(i -> "value-" + i)
                .collect(toImmutableList());
    }

    private static boolean hasScrollQueryParam(String query)
    {
        if (query == null || query.isEmpty()) {
            return false;
        }
        return Arrays.stream(query.split("&"))
                .anyMatch(param -> param.equals("scroll") || param.startsWith("scroll="));
    }

    private static int parseSize(String body)
    {
        JsonNode root = JSON_MAPPER.readTree(body);
        assertThat(root.has("size")).isTrue();
        return root.get("size").asInt();
    }

    private record RecordedRequest(String method, String path, String query, String body) {}

    private static final class RecordingOpenSearchServer
            implements AutoCloseable
    {
        private final HttpServer server;
        private final List<List<String>> pages;
        private final AtomicInteger pageIndex = new AtomicInteger();
        private final List<RecordedRequest> recordedRequests = Collections.synchronizedList(new ArrayList<>());

        private RecordingOpenSearchServer(List<List<String>> pages)
                throws IOException
        {
            this.pages = ImmutableList.copyOf(pages);
            this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            this.server.createContext("/", this::handle);
            this.server.start();
        }

        private String host()
        {
            return server.getAddress().getAddress().getHostAddress();
        }

        private int port()
        {
            return server.getAddress().getPort();
        }

        private List<RecordedRequest> requests()
        {
            synchronized (recordedRequests) {
                return ImmutableList.copyOf(recordedRequests);
            }
        }

        private void handle(HttpExchange exchange)
                throws IOException
        {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String query = exchange.getRequestURI().getRawQuery();
            String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
            recordedRequests.add(new RecordedRequest(method, path, query, body));

            String responseBody;
            if (path.equals("/_search/scroll") && method.equals("DELETE")) {
                responseBody = "{\"succeeded\":true,\"num_freed\":1}";
            }
            else if (path.equals("/_search/scroll")) {
                responseBody = buildSearchResponse(nextPageHits(), Optional.of(TEST_SCROLL_ID));
            }
            else if (path.endsWith("/_search")) {
                Optional<String> scrollId = hasScrollQueryParam(query) ? Optional.of(TEST_SCROLL_ID) : Optional.empty();
                responseBody = buildSearchResponse(nextPageHits(), scrollId);
            }
            else {
                sendResponse(exchange, 404, "{\"error\":\"unexpected path: " + path + "\"}");
                return;
            }

            sendResponse(exchange, 200, responseBody);
        }

        private List<String> nextPageHits()
        {
            int index = pageIndex.getAndIncrement();
            if (index >= pages.size()) {
                return ImmutableList.of();
            }
            return pages.get(index);
        }

        private static String buildSearchResponse(List<String> values, Optional<String> scrollId)
        {
            StringBuilder hitsJson = new StringBuilder();
            for (int i = 0; i < values.size(); i++) {
                if (i > 0) {
                    hitsJson.append(',');
                }
                hitsJson.append("{\"_index\":\"")
                        .append(TEST_INDEX)
                        .append("\",\"_id\":\"doc-")
                        .append(i)
                        .append("\",\"_score\":null,\"_source\":{\"name\":\"")
                        .append(values.get(i))
                        .append("\"}}");
            }

            String scrollField = scrollId.map(id -> "\"_scroll_id\":\"" + id + "\",").orElse("");
            return "{"
                    + scrollField
                    + "\"took\":1,"
                    + "\"timed_out\":false,"
                    + "\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0},"
                    + "\"hits\":{\"total\":{\"value\":" + values.size() + ",\"relation\":\"eq\"},\"max_score\":null,\"hits\":[" + hitsJson + "]}"
                    + "}";
        }

        private static void sendResponse(HttpExchange exchange, int statusCode, String body)
                throws IOException
        {
            byte[] bytes = body.getBytes(UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(statusCode, bytes.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(bytes);
            }
        }

        @Override
        public void close()
        {
            server.stop(0);
        }
    }
}
