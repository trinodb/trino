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
import io.airlift.slice.Slices;
import io.trino.plugin.opensearch.client.IndexMetadata;
import io.trino.plugin.opensearch.client.IndexMetadata.PrimitiveType;
import io.trino.plugin.opensearch.client.OpenSearchClient;
import io.trino.plugin.opensearch.decoders.VarcharDecoder;
import io.trino.plugin.opensearch.ptf.RawQuery;
import io.trino.plugin.opensearch.ptf.RawQuery.RawQueryFunction;
import io.trino.plugin.opensearch.ptf.RawQuery.RawQueryFunctionHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.trino.plugin.opensearch.OpenSearchErrorCode.OPENSEARCH_CONNECTION_ERROR;
import static io.trino.plugin.opensearch.OpenSearchMetadata.PASSTHROUGH_QUERY_RESULT_COLUMN_METADATA;
import static io.trino.spi.expression.StandardFunctions.AND_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LIKE_FUNCTION_NAME;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestOpenSearchMetadata
{
    @Test
    public void testLikeToRegexp()
    {
        assertThat(likeToRegexp("a_b_c", Optional.empty())).isEqualTo("a.b.c");
        assertThat(likeToRegexp("a%b%c", Optional.empty())).isEqualTo("a.*b.*c");
        assertThat(likeToRegexp("a%b_c", Optional.empty())).isEqualTo("a.*b.c");
        assertThat(likeToRegexp("a[b", Optional.empty())).isEqualTo("a\\[b");
        assertThat(likeToRegexp("a_\\_b", Optional.of("\\"))).isEqualTo("a._b");
        assertThat(likeToRegexp("a$_b", Optional.of("$"))).isEqualTo("a_b");
        assertThat(likeToRegexp("s_.m%ex\\t", Optional.of("$"))).isEqualTo("s.\\.m.*ex\\\\t");
        assertThat(likeToRegexp("\000%", Optional.empty())).isEqualTo("\000.*");
        assertThat(likeToRegexp("\000%", Optional.of("\000"))).isEqualTo("%");
        assertThat(likeToRegexp("中文%", Optional.empty())).isEqualTo("中文.*");
        assertThat(likeToRegexp("こんにちは%", Optional.empty())).isEqualTo("こんにちは.*");
        assertThat(likeToRegexp("안녕하세요%", Optional.empty())).isEqualTo("안녕하세요.*");
        assertThat(likeToRegexp("Привет%", Optional.empty())).isEqualTo("Привет.*");
    }

    @Test
    public void testSingleMetadataRequestPerTransactionQueryLifecycle()
            throws IOException
    {
        String ordersMapping =
                """
                {
                  "orders": {
                    "mappings": {
                      "properties": {
                        "clerk": { "type": "keyword" },
                        "comment": { "type": "keyword" },
                        "notes": { "type": "text" },
                        "orderkey": { "type": "long" }
                      }
                    }
                  }
                }
                """;
        List<String> requestedPaths = new CopyOnWriteArrayList<>();

        try (TestHttpServer server = TestHttpServer.start((path, exchange) -> {
            requestedPaths.add(path);
            if ("/orders/_mappings".equals(path)) {
                sendJson(exchange, 200, ordersMapping);
                return;
            }
            sendJson(exchange, 404, "{}");
        })) {
            OpenSearchConfig config = createConfig(server.port());
            OpenSearchClient client = createClient(config);
            try {
                OpenSearchMetadata metadata = new OpenSearchMetadata(TESTING_TYPE_MANAGER, client, config);

                OpenSearchTableHandle tableHandle = metadata.getTableHandle(
                        SESSION,
                        new SchemaTableName("default", "orders"),
                        Optional.empty(),
                        Optional.empty());
                assertThat(tableHandle).isNotNull();
                assertThat(tableHandle.index()).isEqualTo("orders");

                Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(SESSION, tableHandle);
                assertThat(columnHandles).containsKeys("clerk", "comment", "notes", "orderkey", "_id", "_source", "_score");

                ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(SESSION, tableHandle);
                assertThat(tableMetadata.getColumns())
                        .extracting(ColumnMetadata::getName)
                        .contains("clerk", "comment", "notes", "orderkey");

                ConnectorExpression twoLikeConjuncts = new Call(
                        BOOLEAN,
                        AND_FUNCTION_NAME,
                        ImmutableList.of(
                                likeCall("clerk", "Clerk%"),
                                likeCall("comment", "%urgent%")));
                Constraint constraint = new Constraint(
                        TupleDomain.all(),
                        twoLikeConjuncts,
                        ImmutableMap.of(
                                "clerk", columnHandles.get("clerk"),
                                "comment", columnHandles.get("comment")));

                ConstraintApplicationResult<ConnectorTableHandle> result = metadata.applyFilter(SESSION, tableHandle, constraint)
                        .orElseThrow();
                OpenSearchTableHandle updatedHandle = (OpenSearchTableHandle) result.getHandle();
                assertThat(updatedHandle.regexes())
                        .containsEntry("clerk", "Clerk.*")
                        .containsEntry("comment", ".*urgent.*");
                assertThat(result.getRemainingExpression()).contains(Constant.TRUE);

                // Before: 6 GET /orders/_mappings requests (indexExists + getIndexMetadata in getTableHandle,
                // getColumnHandles, getTableMetadata, and 2x in applyFilter for 2 LIKE conjuncts).
                // After: 1 GET /orders/_mappings request (-83%).
                assertThat(requestedPaths).containsExactly("/orders/_mappings");
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testStreamRelationColumnsAppliesFilterBeforeFetchingMappings()
            throws IOException
    {
        String catIndicesJson = IntStream.range(0, 10)
                .mapToObj(i -> "{\"index\":\"idx_" + i + "\",\"docs.count\":\"5\",\"docs.deleted\":\"0\"}")
                .collect(Collectors.joining(",", "[", "]"));
        List<String> mappingRequests = new CopyOnWriteArrayList<>();

        try (TestHttpServer server = TestHttpServer.start((path, exchange) -> {
            if (path.startsWith("/_cat/indices")) {
                sendJson(exchange, 200, catIndicesJson);
                return;
            }
            if ("/_aliases".equals(path)) {
                sendJson(exchange, 200, "{}");
                return;
            }
            if (path.endsWith("/_mappings")) {
                mappingRequests.add(path);
                String indexName = path.substring(1, path.length() - "/_mappings".length());
                if ("idx_404".equals(indexName)) {
                    sendJson(exchange, 404, "{}");
                    return;
                }
                if ("idx_invalid".equals(indexName)) {
                    sendJson(exchange, 200,
                            """
                            {
                              "idx_invalid": {
                                "mappings": {
                                  "_meta": {
                                    "trino": {
                                      "bad": { "isArray": true, "asRawJson": true }
                                    }
                                  },
                                  "properties": {
                                    "bad": { "type": "keyword" }
                                  }
                                }
                              }
                            }
                            """);
                    return;
                }
                sendJson(exchange, 200,
                        """
                        {
                          "%s": {
                            "mappings": {
                              "properties": {
                                "col_a": { "type": "keyword" }
                              }
                            }
                          }
                        }
                        """.formatted(indexName));
                return;
            }
            sendJson(exchange, 404, "{}");
        })) {
            OpenSearchConfig config = createConfig(server.port());
            OpenSearchClient client = createClient(config);
            try {
                OpenSearchMetadata metadata = new OpenSearchMetadata(TESTING_TYPE_MANAGER, client, config);

                // Wrong schema returns empty iterator with zero HTTP calls
                assertThat(metadata.streamRelationColumns(SESSION, Optional.of("other"), Set::copyOf))
                        .isExhausted();
                assertThat(mappingRequests).isEmpty();

                // Deprecated streamTableColumns throws UnsupportedOperationException
                assertThatThrownBy(() -> metadata.streamTableColumns(SESSION, new SchemaTablePrefix("default")))
                        .isInstanceOf(UnsupportedOperationException.class);

                // 10 indexes listed, relationFilter allows only 1 -> only 1 /_mappings request (10 -> 1, -90%)
                List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                        SESSION,
                        Optional.of("default"),
                        tables -> {
                            assertThat(tables).hasSize(10);
                            return ImmutableSet.of(new SchemaTableName("default", "idx_3"));
                        }));

                assertThat(results).hasSize(1);
                assertThat(results.getFirst().name()).isEqualTo(new SchemaTableName("default", "idx_3"));
                assertThat(results.getFirst().tableColumns().orElseThrow())
                        .extracting(ColumnMetadata::getName)
                        .contains("col_a");
                assertThat(mappingRequests).containsExactly("/idx_3/_mappings");

                // Concurrent 404 and OPENSEARCH_INVALID_METADATA tables are skipped cleanly
                List<RelationColumnsMetadata> edgeCaseResults = ImmutableList.copyOf(metadata.streamRelationColumns(
                        SESSION,
                        Optional.of("default"),
                        _ -> ImmutableSet.of(
                                new SchemaTableName("default", "idx_404"),
                                new SchemaTableName("default", "idx_invalid"),
                                new SchemaTableName("default", "idx_7"))));
                assertThat(edgeCaseResults)
                        .extracting(RelationColumnsMetadata::name)
                        .containsExactly(new SchemaTableName("default", "idx_7"));
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testMissingEmptyAndErrorResponses()
            throws IOException
    {
        List<String> requestedPaths = new CopyOnWriteArrayList<>();

        try (TestHttpServer server = TestHttpServer.start((path, exchange) -> {
            requestedPaths.add(path);
            switch (path) {
                case "/missing/_mappings" -> sendJson(exchange, 404, "{\"error\":{\"type\":\"index_not_found_exception\"}}");
                case "/empty_body/_mappings" -> sendJson(exchange, 200, "{}");
                case "/empty_mappings/_mappings" -> sendJson(exchange, 200, "{\"empty_mappings\":{\"mappings\":{}}}");
                case "/unauthorized/_mappings" -> sendJson(exchange, 401, "{\"error\":\"unauthorized\"}");
                case "/forbidden/_mappings" -> sendJson(exchange, 403, "{\"error\":\"forbidden\"}");
                case "/server_error/_mappings" -> sendJson(exchange, 500, "{\"error\":\"internal_error\"}");
                default -> sendJson(exchange, 404, "{}");
            }
        })) {
            OpenSearchConfig config = createConfig(server.port());
            OpenSearchClient client = createClient(config);
            try {
                OpenSearchMetadata metadata = new OpenSearchMetadata(TESTING_TYPE_MANAGER, client, config);

                // 404 -> Optional.empty() and null table handle in a single request
                assertThat(client.getIndexMetadataIfExists("missing")).isEmpty();
                requestedPaths.clear();
                assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("default", "missing"), Optional.empty(), Optional.empty()))
                        .isNull();
                assertThat(requestedPaths).containsExactly("/missing/_mappings");

                // Empty {} body -> Optional.empty() and null table handle (no NoSuchElementException)
                assertThat(client.getIndexMetadataIfExists("empty_body")).isEmpty();
                assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("default", "empty_body"), Optional.empty(), Optional.empty()))
                        .isNull();

                // Empty mappings object -> present with empty fields, null table handle
                Optional<IndexMetadata> emptyMappings = client.getIndexMetadataIfExists("empty_mappings");
                assertThat(emptyMappings).isPresent();
                assertThat(emptyMappings.get().schema().fields()).isEmpty();
                assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("default", "empty_mappings"), Optional.empty(), Optional.empty()))
                        .isNull();

                // 401 / 403 / 500 -> rethrown directly as TrinoException(OPENSEARCH_CONNECTION_ERROR)
                for (String index : List.of("unauthorized", "forbidden", "server_error")) {
                    assertTrinoExceptionThrownBy(() -> client.getIndexMetadataIfExists(index))
                            .hasErrorCode(OPENSEARCH_CONNECTION_ERROR);
                    assertTrinoExceptionThrownBy(() -> metadata.getTableHandle(SESSION, new SchemaTableName("default", index), Optional.empty(), Optional.empty()))
                            .hasErrorCode(OPENSEARCH_CONNECTION_ERROR);
                }
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testApplyFilterLikePushdownGuards()
            throws IOException
    {
        List<String> requestedPaths = new CopyOnWriteArrayList<>();

        try (TestHttpServer server = TestHttpServer.start((path, exchange) -> {
            requestedPaths.add(path);
            sendJson(exchange, 500, "{}");
        })) {
            OpenSearchConfig config = createConfig(server.port());
            OpenSearchClient client = createClient(config);
            try {
                OpenSearchMetadata metadata = new OpenSearchMetadata(TESTING_TYPE_MANAGER, client, config);
                OpenSearchTableHandle tableHandle = new OpenSearchTableHandle(OpenSearchTableHandle.Type.SCAN, "default", "orders", Optional.empty());

                OpenSearchColumnHandle topLevelKeyword = new OpenSearchColumnHandle(
                        ImmutableList.of("kw"),
                        VARCHAR,
                        new PrimitiveType("keyword"),
                        new VarcharDecoder.Descriptor("kw"),
                        true);
                OpenSearchColumnHandle nestedKeyword = new OpenSearchColumnHandle(
                        ImmutableList.of("nested", "kw"),
                        VARCHAR,
                        new PrimitiveType("keyword"),
                        new VarcharDecoder.Descriptor("nested.kw"),
                        true);
                OpenSearchColumnHandle keywordNoPredicates = new OpenSearchColumnHandle(
                        ImmutableList.of("kw_no_pred"),
                        VARCHAR,
                        new PrimitiveType("keyword"),
                        new VarcharDecoder.Descriptor("kw_no_pred"),
                        false);
                OpenSearchColumnHandle topLevelText = new OpenSearchColumnHandle(
                        ImmutableList.of("txt"),
                        VARCHAR,
                        new PrimitiveType("text"),
                        new VarcharDecoder.Descriptor("txt"),
                        false);

                ConnectorExpression nestedLike = likeCall("nested_kw", "foo%");
                ConnectorExpression noPredLike = likeCall("kw_no_pred", "bar%");
                ConnectorExpression textLike = likeCall("txt", "baz%");
                ConnectorExpression topLevelLike = likeCall("kw", "ok%");

                ConnectorExpression expression = new Call(
                        BOOLEAN,
                        AND_FUNCTION_NAME,
                        ImmutableList.of(topLevelLike, nestedLike, noPredLike, textLike));

                Constraint constraint = new Constraint(
                        TupleDomain.all(),
                        expression,
                        ImmutableMap.of(
                                "kw", topLevelKeyword,
                                "nested_kw", nestedKeyword,
                                "kw_no_pred", keywordNoPredicates,
                                "txt", topLevelText));

                ConstraintApplicationResult<ConnectorTableHandle> result = metadata.applyFilter(SESSION, tableHandle, constraint)
                        .orElseThrow();

                OpenSearchTableHandle updatedHandle = (OpenSearchTableHandle) result.getHandle();
                assertThat(updatedHandle.regexes()).containsExactly(Map.entry("kw", "ok.*"));
                assertThat(result.getRemainingExpression()).contains(
                        new Call(BOOLEAN, AND_FUNCTION_NAME, ImmutableList.of(nestedLike, noPredLike, textLike)));

                // Zero HTTP calls during applyFilter
                assertThat(requestedPaths).isEmpty();
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testTransactionScopedCacheIsolation()
            throws IOException
    {
        AtomicInteger mappingsFetchCount = new AtomicInteger();

        try (TestHttpServer server = TestHttpServer.start((path, exchange) -> {
            if ("/_nodes/http".equals(path)) {
                sendJson(exchange, 200, "{\"nodes\":{}}");
                return;
            }
            if ("/orders/_mappings".equals(path)) {
                int fetch = mappingsFetchCount.incrementAndGet();
                if (fetch == 1) {
                    sendJson(exchange, 200,
                            """
                            {
                              "orders": {
                                "mappings": {
                                  "properties": {
                                    "col_v1": { "type": "keyword" }
                                  }
                                }
                              }
                            }
                            """);
                }
                else {
                    sendJson(exchange, 200,
                            """
                            {
                              "orders": {
                                "mappings": {
                                  "properties": {
                                    "col_v1": { "type": "keyword" },
                                    "col_v2": { "type": "long" }
                                  }
                                }
                              }
                            }
                            """);
                }
                return;
            }
            sendJson(exchange, 404, "{}");
        })) {
            Connector connector = new OpenSearchConnectorFactory().create(
                    "opensearch",
                    ImmutableMap.of(
                            "opensearch.host", InetAddress.getLoopbackAddress().getHostAddress(),
                            "opensearch.port", String.valueOf(server.port()),
                            "opensearch.ignore-publish-address", "true"),
                    new TestingConnectorContext());
            try {
                ConnectorTransactionHandle tx1 = connector.beginTransaction(IsolationLevel.READ_COMMITTED, true, true);
                ConnectorMetadata metadata1 = connector.getMetadata(SESSION, tx1);

                ConnectorTableHandle handle1 = metadata1.getTableHandle(SESSION, new SchemaTableName("default", "orders"), Optional.empty(), Optional.empty());
                assertThat(handle1).isNotNull();
                assertThat(metadata1.getTableMetadata(SESSION, handle1).getColumns())
                        .extracting(ColumnMetadata::getName)
                        .contains("col_v1")
                        .doesNotContain("col_v2");
                assertThat(mappingsFetchCount.get()).isEqualTo(1);

                // Second call in the same transaction uses the transaction-scoped cache
                assertThat(metadata1.getColumnHandles(SESSION, handle1)).containsKey("col_v1").doesNotContainKey("col_v2");
                assertThat(mappingsFetchCount.get()).isEqualTo(1);

                // New transaction gets a distinct metadata instance and sees updated schema
                ConnectorTransactionHandle tx2 = connector.beginTransaction(IsolationLevel.READ_COMMITTED, true, true);
                ConnectorMetadata metadata2 = connector.getMetadata(SESSION, tx2);
                assertThat(metadata2).isNotSameAs(metadata1);

                ConnectorTableHandle handle2 = metadata2.getTableHandle(SESSION, new SchemaTableName("default", "orders"), Optional.empty(), Optional.empty());
                assertThat(handle2).isNotNull();
                assertThat(metadata2.getTableMetadata(SESSION, handle2).getColumns())
                        .extracting(ColumnMetadata::getName)
                        .contains("col_v1", "col_v2");
                assertThat(mappingsFetchCount.get()).isEqualTo(2);
            }
            finally {
                connector.shutdown();
            }
        }
    }

    @Test
    public void testRawQueryTableFunction()
            throws IOException
    {
        RawQueryFunction function = (RawQueryFunction) new RawQuery().get();
        Map<String, Argument> arguments = ImmutableMap.of(
                "SCHEMA", new ScalarArgument(VARCHAR, Slices.utf8Slice("default")),
                "INDEX", new ScalarArgument(VARCHAR, Slices.utf8Slice("orders")),
                "QUERY", new ScalarArgument(VARCHAR, Slices.utf8Slice("{\"query\":{\"match_all\":{}}}")));

        TableFunctionAnalysis analysis = function.analyze(SESSION, OpenSearchTransactionHandle.INSTANCE, arguments, null);
        assertThat(analysis.getReturnedType())
                .contains(new Descriptor(ImmutableList.of(new Descriptor.Field(
                        PASSTHROUGH_QUERY_RESULT_COLUMN_METADATA.getName(),
                        Optional.of(PASSTHROUGH_QUERY_RESULT_COLUMN_METADATA.getType())))));
        assertThat(analysis.getHandle()).isInstanceOf(RawQueryFunctionHandle.class);

        RawQueryFunctionHandle functionHandle = (RawQueryFunctionHandle) analysis.getHandle();
        OpenSearchTableHandle tableHandle = (OpenSearchTableHandle) functionHandle.getTableHandle();
        assertThat(tableHandle.type()).isEqualTo(OpenSearchTableHandle.Type.QUERY);
        assertThat(tableHandle.schema()).isEqualTo("default");
        assertThat(tableHandle.index()).isEqualTo("orders");
        assertThat(tableHandle.query()).contains("{\"query\":{\"match_all\":{}}}");

        List<String> requestedPaths = new CopyOnWriteArrayList<>();
        try (TestHttpServer server = TestHttpServer.start((path, exchange) -> {
            requestedPaths.add(path);
            sendJson(exchange, 500, "{}");
        })) {
            OpenSearchConfig config = createConfig(server.port());
            OpenSearchClient client = createClient(config);
            try {
                OpenSearchMetadata metadata = new OpenSearchMetadata(TESTING_TYPE_MANAGER, client, config);
                TableFunctionApplicationResult<ConnectorTableHandle> applied = metadata.applyTableFunction(SESSION, functionHandle)
                        .orElseThrow();
                assertThat(applied.getTableHandle()).isEqualTo(tableHandle);
                assertThat(applied.getColumnHandles())
                        .extracting(column -> ((OpenSearchColumnHandle) column).name())
                        .containsExactly(PASSTHROUGH_QUERY_RESULT_COLUMN_METADATA.getName());
                assertThat(requestedPaths).isEmpty();
            }
            finally {
                client.close();
            }
        }
    }

    private static Call likeCall(String columnVariable, String pattern)
    {
        return new Call(
                BOOLEAN,
                LIKE_FUNCTION_NAME,
                ImmutableList.of(
                        new Variable(columnVariable, VARCHAR),
                        new Constant(Slices.utf8Slice(pattern), VARCHAR)));
    }

    private static OpenSearchConfig createConfig(int port)
    {
        return new OpenSearchConfig()
                .setHosts(ImmutableList.of(InetAddress.getLoopbackAddress().getHostAddress()))
                .setPort(port)
                .setIgnorePublishAddress(true);
    }

    private static OpenSearchClient createClient(OpenSearchConfig config)
    {
        return new OpenSearchClient(config, Optional.empty(), Optional.empty());
    }

    private static void sendJson(HttpExchange exchange, int statusCode, String body)
    {
        byte[] bytes = body.getBytes(UTF_8);
        try {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(statusCode, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static String likeToRegexp(String pattern, Optional<String> escapeChar)
    {
        return OpenSearchMetadata.likeToRegexp(Slices.utf8Slice(pattern), escapeChar.map(Slices::utf8Slice));
    }

    private static final class TestHttpServer
            implements AutoCloseable
    {
        private final HttpServer server;

        private TestHttpServer(HttpServer server)
        {
            this.server = server;
        }

        static TestHttpServer start(BiConsumer<String, HttpExchange> handler)
                throws IOException
        {
            HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", exchange -> {
                String path = exchange.getRequestURI().getRawPath();
                if (exchange.getRequestURI().getRawQuery() != null) {
                    path = path + "?" + exchange.getRequestURI().getRawQuery();
                }
                handler.accept(path, exchange);
            });
            server.start();
            return new TestHttpServer(server);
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
