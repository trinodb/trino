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

import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import com.google.common.net.HostAndPort;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.QueryRunner;
import org.apache.hc.client5.http.impl.async.HttpAsyncClientBuilder;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.core5.http.HttpHost;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Isolated;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
import tools.jackson.databind.json.JsonMapper;

import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Base64;
import java.util.Optional;

import static com.google.common.io.Resources.getResource;
import static io.airlift.testing.Closeables.closeAll;
import static io.trino.plugin.base.ssl.SslUtils.createSSLContext;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@Isolated
@TestInstance(PER_CLASS)
public class TestPasswordAuthentication
{
    private static final String USER = "admin";
    private static final String PASSWORD = "admin";
    private static final String RESTRICTED_USER = "restricted";
    private static final String RESTRICTED_PASSWORD = "Kd8!vQm2#pLw";

    private OpenSearchServer opensearch;
    private RestHighLevelClient client;
    private QueryAssertions assertions;
    private QueryAssertions restrictedAssertions;

    @BeforeAll
    public void setUp()
            throws Exception
    {
        // The v4 privileges evaluation, which resolves patterns to the indexes the role may access, needs OpenSearch 3.7
        opensearch = new OpenSearchServer("opensearchproject/opensearch:3.10.1", true, ImmutableMap.<String, String>builder()
                .put("opensearch.yml", loadResource("opensearch.yml"))
                .put("esnode.pem", loadResource("esnode.pem"))
                .put("esnode-key.pem", loadResource("esnode-key.pem"))
                .put("root-ca.pem", loadResource("root-ca.pem"))
                .buildOrThrow());

        HostAndPort address = opensearch.getAddress();
        client = createSecureClient(address);

        request("PATCH", "/_plugins/_security/api/securityconfig",
                """
                [{"op": "add", "path": "/config/dynamic/privileges_evaluation_type", "value": "v4"}]
                """);
        // The role may get the index metadata of only one index its pattern covers, but may search both
        request("PUT", "/_plugins/_security/api/roles/" + RESTRICTED_USER,
                """
                {
                    "cluster_permissions": ["cluster:monitor/*", "indices:data/read/scroll", "indices:data/read/scroll/clear"],
                    "index_permissions": [
                        {
                            "index_patterns": ["partial_*"],
                            "allowed_actions": ["read", "indices:admin/mappings/get", "indices:admin/aliases/get", "indices:admin/shards/search_shards", "indices:monitor/*"]
                        },
                        {
                            "index_patterns": ["partial_a"],
                            "allowed_actions": ["indices:admin/get"]
                        }
                    ]
                }
                """);
        request("PUT", "/_plugins/_security/api/internalusers/" + RESTRICTED_USER, format("{\"password\": \"%s\", \"backend_roles\": []}", RESTRICTED_PASSWORD));
        request("PUT", "/_plugins/_security/api/rolesmapping/" + RESTRICTED_USER, format("{\"users\": [\"%s\"]}", RESTRICTED_USER));

        assertions = new QueryAssertions(createQueryRunner(USER, PASSWORD));
        restrictedAssertions = new QueryAssertions(createQueryRunner(RESTRICTED_USER, RESTRICTED_PASSWORD));
    }

    private QueryRunner createQueryRunner(String user, String password)
            throws Exception
    {
        return OpenSearchQueryRunner.builder(opensearch.getAddress())
                .addConnectorProperties(ImmutableMap.<String, String>builder()
                        .put("opensearch.security", "PASSWORD")
                        .put("opensearch.auth.user", user)
                        .put("opensearch.auth.password", password)
                        .put("opensearch.tls.enabled", "true")
                        .put("opensearch.tls.verify-hostnames", "false")
                        .put("opensearch.tls.truststore-path", new File(getResource("truststore.jks").toURI()).getPath())
                        .put("opensearch.tls.truststore-password", "123456")
                        .buildOrThrow())
                .build();
    }

    @SuppressWarnings("deprecation")
    private RestHighLevelClient createSecureClient(HostAndPort address)
    {
        return new RestHighLevelClient(RestClient.builder(new HttpHost("https", address.getHost(), address.getPort()))
                .setHttpClientConfigCallback(this::setupSslContext));
    }

    private HttpAsyncClientBuilder setupSslContext(HttpAsyncClientBuilder clientBuilder)
    {
        try {
            return clientBuilder.setConnectionManager(PoolingAsyncClientConnectionManagerBuilder.create()
                    .setTlsStrategy(ClientTlsStrategyBuilder.create()
                            .setSslContext(createSSLContext(
                                    Optional.empty(),
                                    Optional.empty(),
                                    Optional.of(new File(Resources.getResource("truststore.jks").toURI())),
                                    Optional.of("123456")))
                            .buildAsync())
                    .build());
        }
        catch (GeneralSecurityException | IOException | URISyntaxException e) {
            throw new RuntimeException(e);
        }
    }

    @AfterAll
    public final void destroy()
            throws IOException
    {
        closeAll(
                () -> assertions.close(),
                () -> restrictedAssertions.close(),
                () -> opensearch.close(),
                () -> client.close());

        assertions = null;
        restrictedAssertions = null;
        opensearch = null;
        client = null;
    }

    @Test
    public void test()
            throws IOException
    {
        request("POST", "/test/_doc?refresh", new JsonMapper().writeValueAsString(ImmutableMap.of("value", 42L)));

        assertThat(assertions.query("SELECT * FROM test"))
                .matches("VALUES BIGINT '42'");
    }

    @Test
    public void testPredicatePushdownRequiresMetadataOfEveryIndex()
            throws IOException
    {
        request("PUT", "/partial_a",
                """
                {"mappings": {"properties": {"key": {"type": "keyword"}}}}
                """);
        request("PUT", "/partial_b",
                """
                {
                    "settings": {"analysis": {"normalizer": {"lowercase_normalizer": {"type": "custom", "filter": ["lowercase"]}}}},
                    "mappings": {"properties": {"key": {"type": "keyword", "normalizer": "lowercase_normalizer"}}}
                }
                """);
        request("POST", "/partial_a/_doc?refresh", "{\"key\": \"x\"}");
        request("POST", "/partial_b/_doc?refresh", "{\"key\": \"X\"}");

        // The pattern metadata covers only partial_a, whose plain keyword alone would allow push down
        assertThat(restrictedAssertions.query("SELECT key FROM \"partial_*\" WHERE key = 'x'"))
                .matches("VALUES VARCHAR 'x'")
                .isNotFullyPushedDown(FilterNode.class);

        // The pattern covers no index whose metadata the role may get, so the columns come from the mappings
        assertThat(restrictedAssertions.query("SELECT key FROM \"partial_b*\""))
                .matches("VALUES VARCHAR 'X'");
    }

    private void request(String method, String path, String json)
            throws IOException
    {
        Request request = new Request(method, path);
        request.setJsonEntity(json);
        request.setOptions(RequestOptions.DEFAULT.toBuilder()
                .addHeader("Authorization", format("Basic %s", Base64.getEncoder().encodeToString(format("%s:%s", USER, PASSWORD).getBytes(StandardCharsets.UTF_8)))));
        client.getLowLevelClient().performRequest(request);
    }

    private static String loadResource(String file)
            throws IOException
    {
        return Resources.toString(getResource(file), UTF_8);
    }
}
