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
package io.trino.tests.product.spooling;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.TpchTableResults;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.util.List;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke test verifying filesystem result spooling with Floci S3 storage.
 */
@ProductTest
@RequiresEnvironment(SpoolingEnvironment.class)
@TestGroup.Spooling
@TestGroup.ProfileSpecificTests
class TestFilesystemSpooling
{
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    void testResultsAreSpooled(SpoolingEnvironment env)
            throws Exception
    {
        URI coordinatorUri = URI.create(env.getTrinoJdbcUrl().replace("jdbc:trino:", "http:"));
        try (HttpClient client = HttpClient.newHttpClient()) {
            JsonNode results = send(client, HttpRequest.newBuilder(coordinatorUri.resolve("/v1/statement"))
                    .header("X-Trino-User", "hive")
                    .header("X-Trino-Query-Data-Encoding", "json")
                    .POST(BodyPublishers.ofString("SELECT * FROM tpch.tiny.nation")));
            try {
                while (!results.has("data")) {
                    results = send(client, HttpRequest.newBuilder(URI.create(results.required("nextUri").asString())));
                }
                JsonNode data = results.get("data");
                assertThat(data.path("encoding").asString()).isEqualTo("json");
                assertThat(data.path("segments"))
                        .isNotEmpty()
                        .allSatisfy(segment -> assertThat(segment.path("type").asString()).isEqualTo("spooled"));
            }
            finally {
                if (results.has("nextUri")) {
                    client.send(
                            HttpRequest.newBuilder(URI.create(results.required("nextUri").asString())).DELETE().build(),
                            HttpResponse.BodyHandlers.discarding());
                }
            }
        }
        List<String> segmentsAfterHttp = env.listSpooledSegments();
        assertThat(segmentsAfterHttp).isNotEmpty();

        // Also verify JDBC spools, reads, and decodes segments end-to-end
        assertThat(env.executeTrino("SELECT * FROM tpch.tiny.nation"))
                .containsOnly(TpchTableResults.NATION_ROWS);
        assertThat(env.listSpooledSegments())
                .as("JDBC query should write additional spooled segments")
                .hasSizeGreaterThan(segmentsAfterHttp.size());
    }

    private static JsonNode send(HttpClient client, HttpRequest.Builder request)
            throws IOException, InterruptedException
    {
        HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return OBJECT_MAPPER.readTree(response.body());
    }
}
