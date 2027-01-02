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
package io.trino.plugin.elasticsearch;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.sun.net.httpserver.HttpServer;
import io.airlift.json.JsonMapperProvider;
import io.airlift.units.Duration;
import io.trino.plugin.elasticsearch.client.ElasticsearchClient;
import io.trino.plugin.elasticsearch.client.IndexMetadata;
import io.trino.plugin.elasticsearch.decoders.VarcharDecoder;
import io.trino.plugin.elasticsearch.expression.TopN;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.IntStream;

import static io.trino.plugin.elasticsearch.ElasticsearchTableHandle.Type.SCAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestScanQueryPageSource
{
    private static final int SCROLL_SIZE = 1_000;
    private static final String INDEX = "test-index";
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();
    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;

    private static final ElasticsearchColumnHandle VALUE_COLUMN = new ElasticsearchColumnHandle(
            ImmutableList.of("value"),
            VARCHAR,
            new IndexMetadata.PrimitiveType("keyword"),
            new VarcharDecoder.Descriptor("value"),
            true,
            true);

    @Test
    public void testLimitBelowScrollSizeWithZeroHits()
            throws IOException
    {
        assertSingleNonScrollSearch(10, 0);
    }

    @Test
    public void testLimitBelowScrollSizeWithPartialHits()
            throws IOException
    {
        assertSingleNonScrollSearch(10, 5);
    }

    @Test
    public void testLimitBelowScrollSizeWithFullHits()
            throws IOException
    {
        assertSingleNonScrollSearch(10, 10);
    }

    @Test
    public void testLimitEqualToScrollSizeWithPartialHits()
            throws IOException
    {
        assertSingleNonScrollSearch(SCROLL_SIZE, 5);
    }

    @Test
    public void testLimitEqualToScrollSizeWithFullHits()
            throws IOException
    {
        assertSingleNonScrollSearch(SCROLL_SIZE, SCROLL_SIZE);
    }

    @Test
    public void testLimitZero()
            throws IOException
    {
        assertSingleNonScrollSearch(0, 0);
    }

    @Test
    public void testLimitAboveScrollSizeUsesScroll()
            throws IOException
    {
        List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        try (FakeElasticsearchServer server = FakeElasticsearchServer.start(requests, request -> {
            if (request.method().equals("POST") && request.path().equals("/" + INDEX + "/_search")) {
                return searchResponse(Optional.of("scroll-1"), 0, SCROLL_SIZE);
            }
            if (request.method().equals("POST") && request.path().equals("/_search/scroll")) {
                return searchResponse(Optional.of("scroll-2"), SCROLL_SIZE, 5);
            }
            if (request.method().equals("DELETE") && request.path().equals("/_search/scroll")) {
                return "{\"succeeded\":true,\"num_freed\":1}";
            }
            throw new AssertionError("Unexpected request: " + request);
        })) {
            ElasticsearchClient client = createClient(server.port());
            try {
                List<String> rows = readAllRows(client, OptionalLong.of(SCROLL_SIZE + 1));

                assertThat(rows).hasSize(SCROLL_SIZE + 1);
                assertThat(rows.getFirst()).isEqualTo("row-0");
                assertThat(rows.getLast()).isEqualTo("row-" + SCROLL_SIZE);

                assertThat(requests).hasSize(3);

                RecordedRequest initial = requests.get(0);
                assertThat(initial.method()).isEqualTo("POST");
                assertThat(initial.path()).isEqualTo("/" + INDEX + "/_search");
                assertThat(initial.query()).contains("scroll=60000ms");
                assertThat(initial.body().get("size").asInt()).isEqualTo(SCROLL_SIZE);
                assertThat(initial.body().has("track_total_hits")).isFalse();

                RecordedRequest nextPage = requests.get(1);
                assertThat(nextPage.method()).isEqualTo("POST");
                assertThat(nextPage.path()).isEqualTo("/_search/scroll");
                assertThat(nextPage.body().get("scroll_id").asString()).isEqualTo("scroll-1");
                assertThat(nextPage.body().get("scroll").asString()).isEqualTo("60000ms");

                RecordedRequest clearScroll = requests.get(2);
                assertThat(clearScroll.method()).isEqualTo("DELETE");
                assertThat(clearScroll.path()).isEqualTo("/_search/scroll");
                assertThat(clearScroll.body().get("scroll_id")).hasSize(1);
                assertThat(clearScroll.body().get("scroll_id").get(0).asString()).isEqualTo("scroll-2");
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testUnboundedScanUsesScroll()
            throws IOException
    {
        List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        try (FakeElasticsearchServer server = FakeElasticsearchServer.start(requests, request -> {
            if (request.method().equals("POST") && request.path().equals("/" + INDEX + "/_search")) {
                return searchResponse(Optional.of("scroll-1"), 0, 2);
            }
            if (request.method().equals("POST") && request.path().equals("/_search/scroll")) {
                String scrollId = request.body().get("scroll_id").asString();
                if (scrollId.equals("scroll-1")) {
                    return searchResponse(Optional.of("scroll-2"), 2, 1);
                }
                if (scrollId.equals("scroll-2")) {
                    return searchResponse(Optional.of("scroll-2"), 3, 0);
                }
            }
            if (request.method().equals("DELETE") && request.path().equals("/_search/scroll")) {
                return "{\"succeeded\":true,\"num_freed\":1}";
            }
            throw new AssertionError("Unexpected request: " + request);
        })) {
            ElasticsearchClient client = createClient(server.port());
            try {
                List<String> rows = readAllRows(client, OptionalLong.empty());

                assertThat(rows).containsExactly("row-0", "row-1", "row-2");

                assertThat(requests).hasSize(4);

                RecordedRequest initial = requests.get(0);
                assertThat(initial.method()).isEqualTo("POST");
                assertThat(initial.path()).isEqualTo("/" + INDEX + "/_search");
                assertThat(initial.query()).contains("scroll=60000ms");
                assertThat(initial.body().get("size").asInt()).isEqualTo(SCROLL_SIZE);
                assertThat(initial.body().has("track_total_hits")).isFalse();

                assertThat(requests.get(1).method()).isEqualTo("POST");
                assertThat(requests.get(1).path()).isEqualTo("/_search/scroll");
                assertThat(requests.get(1).body().get("scroll_id").asString()).isEqualTo("scroll-1");

                assertThat(requests.get(2).method()).isEqualTo("POST");
                assertThat(requests.get(2).path()).isEqualTo("/_search/scroll");
                assertThat(requests.get(2).body().get("scroll_id").asString()).isEqualTo("scroll-2");

                RecordedRequest clearScroll = requests.get(3);
                assertThat(clearScroll.method()).isEqualTo("DELETE");
                assertThat(clearScroll.path()).isEqualTo("/_search/scroll");
                assertThat(clearScroll.body().get("scroll_id")).hasSize(1);
                assertThat(clearScroll.body().get("scroll_id").get(0).asString()).isEqualTo("scroll-2");
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testNegativeLimitRejected()
            throws IOException
    {
        List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        try (FakeElasticsearchServer server = FakeElasticsearchServer.start(requests, request -> {
            throw new AssertionError("Unexpected request: " + request);
        })) {
            ElasticsearchClient client = createClient(server.port());
            try {
                assertThatThrownBy(() -> client.beginSearch(
                        INDEX,
                        0,
                        JSON.objectNode(),
                        Optional.empty(),
                        ImmutableList.of(),
                        ImmutableList.of(),
                        OptionalLong.of(-1)))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("limit must be non-negative");
                assertThat(requests).isEmpty();
            }
            finally {
                client.close();
            }
        }
    }

    private static void assertSingleNonScrollSearch(long limit, int hitCount)
            throws IOException
    {
        List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        try (FakeElasticsearchServer server = FakeElasticsearchServer.start(requests, request -> {
            if (request.method().equals("POST") && request.path().equals("/" + INDEX + "/_search")) {
                return searchResponse(Optional.empty(), 0, hitCount);
            }
            throw new AssertionError("Unexpected request: " + request);
        })) {
            ElasticsearchClient client = createClient(server.port());
            try {
                List<String> rows = readAllRows(client, OptionalLong.of(limit));

                List<String> expectedRows = IntStream.range(0, hitCount)
                        .mapToObj(i -> "row-" + i)
                        .toList();
                assertThat(rows).containsExactlyElementsOf(expectedRows);

                assertThat(requests).hasSize(1);
                RecordedRequest request = requests.getFirst();
                assertThat(request.method()).isEqualTo("POST");
                assertThat(request.path()).isEqualTo("/" + INDEX + "/_search");
                assertThat(request.query()).doesNotContain("scroll=");
                assertThat(request.query()).contains("preference=_shards:0");
                assertThat(request.query()).contains("pre_filter_shard_size=1");
                assertThat(request.query()).contains("allow_partial_search_results=false");
                assertThat(request.body().get("size").asInt()).isEqualTo((int) limit);
                assertThat(request.body().has("track_total_hits")).isFalse();
            }
            finally {
                client.close();
            }
        }
    }

    private static List<String> readAllRows(ElasticsearchClient client, OptionalLong limit)
    {
        Optional<TopN> topN = limit.isPresent()
                ? Optional.of(new TopN(limit.orElseThrow(), ImmutableList.of()))
                : Optional.empty();
        ElasticsearchTableHandle table = new ElasticsearchTableHandle(
                SCAN,
                "default",
                INDEX,
                TupleDomain.all(),
                ImmutableMap.of(),
                Optional.empty(),
                ImmutableSet.of(VALUE_COLUMN),
                ImmutableList.of(),
                ImmutableList.of(),
                topN);
        ElasticsearchSplit split = new ElasticsearchSplit(INDEX, 0, Optional.empty());

        List<String> values = new ArrayList<>();
        try (ScanQueryPageSource pageSource = new ScanQueryPageSource(
                client,
                TESTING_TYPE_MANAGER,
                table,
                split,
                ImmutableList.of(VALUE_COLUMN))) {
            while (!pageSource.isFinished()) {
                SourcePage page = pageSource.getNextSourcePage();
                Block block = page.getBlock(0);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    values.add(VARCHAR.getSlice(block, position).toStringUtf8());
                }
            }
        }
        return values;
    }

    private static ElasticsearchClient createClient(int port)
    {
        ElasticsearchConfig config = new ElasticsearchConfig()
                .setHosts(ImmutableList.of(InetAddress.getLoopbackAddress().getHostAddress()))
                .setPort(port)
                .setScrollSize(SCROLL_SIZE)
                .setScrollTimeout(new Duration(1, MINUTES));
        return new ElasticsearchClient(config, Optional.empty(), Optional.empty());
    }

    private static String searchResponse(Optional<String> scrollId, int startId, int count)
    {
        ObjectNode root = JSON.objectNode();
        scrollId.ifPresent(value -> root.put("_scroll_id", value));
        root.put("timed_out", false);
        root.set("_shards", JSON.objectNode().put("failed", 0));

        ArrayNode hits = JSON.arrayNode();
        for (int i = 0; i < count; i++) {
            int id = startId + i;
            ObjectNode hit = JSON.objectNode();
            hit.put("_id", String.valueOf(id));
            hit.put("_score", 1.0);
            hit.set("_source", JSON.objectNode().put("value", "row-" + id));
            hits.add(hit);
        }
        root.set("hits", JSON.objectNode().set("hits", hits));
        return root.toString();
    }

    private record RecordedRequest(String method, String path, String query, JsonNode body) {}

    private static final class FakeElasticsearchServer
            implements AutoCloseable
    {
        private final HttpServer server;

        private FakeElasticsearchServer(HttpServer server)
        {
            this.server = server;
        }

        static FakeElasticsearchServer start(
                List<RecordedRequest> requests,
                Function<RecordedRequest, String> responder)
                throws IOException
        {
            HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", exchange -> {
                byte[] requestBytes = exchange.getRequestBody().readAllBytes();
                JsonNode body = requestBytes.length > 0 ? JSON_MAPPER.readTree(requestBytes) : JSON.nullNode();
                RecordedRequest request = new RecordedRequest(
                        exchange.getRequestMethod(),
                        exchange.getRequestURI().getPath(),
                        Optional.ofNullable(exchange.getRequestURI().getRawQuery()).orElse(""),
                        body);
                requests.add(request);

                byte[] responseBytes;
                int statusCode;
                try {
                    responseBytes = responder.apply(request).getBytes(UTF_8);
                    statusCode = 200;
                }
                catch (Throwable t) {
                    responseBytes = ("{\"error\":\"" + t.getMessage() + "\"}").getBytes(UTF_8);
                    statusCode = 500;
                }

                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(statusCode, responseBytes.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(responseBytes);
                }
            });
            server.start();
            return new FakeElasticsearchServer(server);
        }

        int port()
        {
            return server.getAddress().getPort();
        }

        @Override
        public void close()
        {
            server.stop(0);
        }
    }
}
