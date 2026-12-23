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
package io.trino.server.ui;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.http.client.FullJsonResponseHandler.JsonResponse;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.json.JsonCodec;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.QueryId;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.http.client.FullJsonResponseHandler.createFullJsonResponseHandler;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.airlift.testing.Closeables.closeAll;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.server.ui.UiStatementResource.WORKBENCH_HEADER;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN;
import static io.trino.testing.TestingAccessControlManager.privilege;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Exercises the statement flow of the Web UI SQL workbench the way the browser does:
 * submit through the Web UI resource, then follow {@code nextUri} of the client protocol.
 */
@TestInstance(PER_CLASS)
@SequentialMethods // access control is changed by a test
class TestUiStatementResource
{
    private static final JsonCodec<Map<String, Object>> RESULTS_CODEC = mapJsonCodec(String.class, Object.class);
    private static final String USER = "test-user";

    private HttpClient client;
    private TestingTrinoServer server;

    @BeforeAll
    void setup()
    {
        client = new JettyHttpClient();
        server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.of(
                        "web-ui.authentication.type", "fixed",
                        "web-ui.user", USER))
                .build();
        server.installPlugin(new TpchPlugin());
        server.createCatalog("tpch", "tpch");
    }

    @AfterAll
    void teardown()
            throws Exception
    {
        closeAll(server, client);
        server = null;
        client = null;
    }

    @Test
    void testWorkbenchPageIsServed()
    {
        StatusResponse response = client.execute(prepareGet().setUri(server.resolve("/ui/workbench")).build(), createStatusResponseHandler());
        assertThat(response.getStatusCode()).isEqualTo(200);
        assertThat(response.getHeader("Content-Type")).startsWith("text/html");
    }

    @Test
    void testMetadataDiscovery()
    {
        assertThat(column(run("SHOW CATALOGS"), 0)).contains("tpch", "system");
        assertThat(column(run("SHOW SCHEMAS FROM tpch"), 0)).contains("tiny", "sf1", "information_schema");
        assertThat(column(run("SHOW TABLES FROM tpch.tiny"), 0)).contains("nation", "lineitem", "orders");
        List<List<Object>> columns = run("DESCRIBE tpch.tiny.nation");
        assertThat(column(columns, 0)).containsExactly("nationkey", "name", "regionkey", "comment");
        assertThat(column(columns, 1)).first().isEqualTo("bigint");
        assertThat(run("SELECT * FROM tpch.tiny.nation LIMIT 100")).hasSize(25);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testExplorerAndPlanStatements()
    {
        // table types of the explorer tree
        List<List<Object>> tables = run("SELECT table_name, table_type FROM tpch.information_schema.tables WHERE table_schema = 'tiny' ORDER BY 1");
        assertThat(tables).contains(ImmutableList.of("nation", "BASE TABLE"), ImmutableList.of("orders", "BASE TABLE"));

        // the check that a listed table can be read
        assertThat(run("SELECT 1 FROM tpch.tiny.nation LIMIT 1")).containsExactly(ImmutableList.of(1));

        assertThat((String) run("SHOW CREATE TABLE tpch.tiny.nation").getFirst().getFirst())
                .startsWith("CREATE TABLE tpch.tiny.nation (")
                .contains("nationkey bigint");

        // the visual plan is built from one operator tree per stage
        String plan = (String) run("EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON) SELECT regionkey, count(*) FROM tpch.tiny.nation GROUP BY regionkey").getFirst().getFirst();
        Map<String, Object> stages = RESULTS_CODEC.fromJson(plan);
        assertThat(stages).containsKey("0");
        assertThat(stages.values()).allSatisfy(stage -> assertThat((Map<String, Object>) stage)
                .containsKeys("name", "descriptor", "outputs", "details", "estimates", "children"));
        assertThat(plan).contains("\"RemoteSource\"").contains("sourceFragmentIds");
    }

    @Test
    void testRunsAsWebUiUser()
    {
        assertThat(run("SELECT current_user")).containsExactly(ImmutableList.of(USER));
    }

    @Test
    void testLargeResultIsReturnedIncrementally()
    {
        JsonResponse<Map<String, Object>> response = submit("SELECT orderkey FROM tpch.tiny.lineitem", ImmutableMap.of());
        long rows = 0;
        int pagesWithData = 0;
        Map<String, Object> results = response.getValue();
        while (true) {
            assertThat(results).doesNotContainKey("error");
            List<List<Object>> data = data(results);
            if (!data.isEmpty()) {
                rows += data.size();
                pagesWithData++;
            }
            if (!results.containsKey("nextUri")) {
                break;
            }
            results = next(results);
        }
        assertThat(rows).isEqualTo(60175);
        assertThat(pagesWithData).isGreaterThan(1);
    }

    @Test
    void testSessionChangesArePropagated()
    {
        JsonResponse<Map<String, Object>> response = submit("USE tpch.tiny", ImmutableMap.of());
        Map<String, Object> results = response.getValue();
        String catalog = response.getHeader("X-Trino-Set-Catalog");
        String schema = response.getHeader("X-Trino-Set-Schema");
        while (results.containsKey("nextUri")) {
            JsonResponse<Map<String, Object>> page = client.execute(
                    prepareGet().setUri(URI.create((String) results.get("nextUri"))).build(),
                    createFullJsonResponseHandler(RESULTS_CODEC));
            results = page.getValue();
            catalog = page.getHeader("X-Trino-Set-Catalog") != null ? page.getHeader("X-Trino-Set-Catalog") : catalog;
            schema = page.getHeader("X-Trino-Set-Schema") != null ? page.getHeader("X-Trino-Set-Schema") : schema;
        }
        assertThat(catalog).isEqualTo("tpch");
        assertThat(schema).isEqualTo("tiny");

        assertThat(drain(submit("SELECT count(*) FROM nation", ImmutableMap.of("X-Trino-Catalog", catalog, "X-Trino-Schema", schema))))
                .containsExactly(ImmutableList.of(25));
    }

    @Test
    void testRejectedWithoutWorkbenchHeader()
    {
        Request request = preparePost()
                .setUri(server.resolve("/ui/api/statement"))
                .setBodyGenerator(createStaticBodyGenerator("SELECT 1", UTF_8))
                .build();
        assertThat(client.execute(request, createStatusResponseHandler()).getStatusCode()).isEqualTo(403);
    }

    @Test
    void testQueryError()
    {
        Map<String, Object> results = submit("SELECT * FROM tpch.tiny.unknown_table", ImmutableMap.of()).getValue();
        while (results.containsKey("nextUri")) {
            results = next(results);
        }
        assertThat(results).containsKey("error");
        Map<?, ?> error = (Map<?, ?>) results.get("error");
        assertThat(error.get("errorName")).isEqualTo("TABLE_NOT_FOUND");
        Map<?, ?> location = (Map<?, ?>) error.get("errorLocation");
        assertThat(location.get("lineNumber")).isEqualTo(1);
        assertThat(location.get("columnNumber")).isEqualTo(15);
    }

    @Test
    void testCancel()
    {
        Map<String, Object> results = submit("SELECT * FROM tpch.sf100.lineitem", ImmutableMap.of()).getValue();
        QueryId queryId = new QueryId((String) results.get("id"));
        results = next(results);

        Request cancel = prepareDelete().setUri(URI.create((String) results.get("nextUri"))).build();
        assertThat(client.execute(cancel, createStatusResponseHandler()).getStatusCode()).isEqualTo(204);
        assertEventually(() -> assertThat(server.getDispatchManager().getQueryInfo(queryId).getState()).isEqualTo(FAILED));
    }

    @Test
    void testAccessControlIsEnforced()
    {
        server.getAccessControl().deny(privilege(USER, "nation", SELECT_COLUMN));
        try {
            Map<String, Object> results = submit("SELECT name FROM tpch.tiny.nation", ImmutableMap.of()).getValue();
            while (results.containsKey("nextUri")) {
                results = next(results);
            }
            assertThat(results).containsKey("error");
            assertThat(((Map<?, ?>) results.get("error")).get("errorName")).isEqualTo("PERMISSION_DENIED");
        }
        finally {
            server.getAccessControl().reset();
        }
    }

    private List<List<Object>> run(String sql)
    {
        return drain(submit(sql, ImmutableMap.of()));
    }

    private JsonResponse<Map<String, Object>> submit(String sql, Map<String, String> headers)
    {
        Request.Builder request = preparePost()
                .setUri(server.resolve("/ui/api/statement"))
                .setHeader(WORKBENCH_HEADER, "true")
                .setBodyGenerator(createStaticBodyGenerator(sql, UTF_8));
        headers.forEach(request::setHeader);
        JsonResponse<Map<String, Object>> response = client.execute(request.build(), createFullJsonResponseHandler(RESULTS_CODEC));
        assertThat(response.getStatusCode()).isEqualTo(200);
        return response;
    }

    private Map<String, Object> next(Map<String, Object> results)
    {
        // the pages of a query are protected by the slug in the URI, as for any protocol client
        return client.execute(
                prepareGet().setUri(URI.create((String) results.get("nextUri"))).build(),
                createFullJsonResponseHandler(RESULTS_CODEC)).getValue();
    }

    private List<List<Object>> drain(JsonResponse<Map<String, Object>> response)
    {
        ImmutableList.Builder<List<Object>> rows = ImmutableList.builder();
        Map<String, Object> results = response.getValue();
        while (true) {
            assertThat(results).doesNotContainKey("error");
            rows.addAll(data(results));
            if (!results.containsKey("nextUri")) {
                return rows.build();
            }
            results = next(results);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<List<Object>> data(Map<String, Object> results)
    {
        return (List<List<Object>>) results.getOrDefault("data", ImmutableList.of());
    }

    private static List<Object> column(List<List<Object>> rows, int index)
    {
        return rows.stream().map(row -> row.get(index)).collect(toImmutableList());
    }
}
