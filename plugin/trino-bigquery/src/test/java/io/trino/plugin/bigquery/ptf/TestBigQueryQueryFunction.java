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
package io.trino.plugin.bigquery.ptf;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.plugin.base.cache.identity.SingletonIdentityCacheMapping;
import io.trino.plugin.base.logging.FormatInterpolator;
import io.trino.plugin.base.logging.SessionInterpolatedValues;
import io.trino.plugin.bigquery.BigQueryClientFactory;
import io.trino.plugin.bigquery.BigQueryConfig;
import io.trino.plugin.bigquery.BigQueryLabelFactory;
import io.trino.plugin.bigquery.BigQueryTableHandle;
import io.trino.plugin.bigquery.BigQueryTransactionHandle;
import io.trino.plugin.bigquery.BigQueryTypeManager;
import io.trino.plugin.bigquery.ViewMaterializationCache;
import io.trino.plugin.bigquery.ptf.Query.QueryFunction;
import io.trino.plugin.bigquery.ptf.Query.QueryHandle;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.zip.GZIPInputStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.bigquery.BigQueryErrorCode.BIGQUERY_INVALID_STATEMENT;
import static io.trino.plugin.bigquery.ViewMaterializationCache.TEMP_TABLE_PREFIX;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestBigQueryQueryFunction
{
    private static final String SELECT_JOB_RESPONSE =
            """
            {
              "kind": "bigquery#job",
              "jobReference": {
                "projectId": "test-project",
                "jobId": "dry_run_select"
              },
              "configuration": {
                "dryRun": true,
                "query": {
                  "query": "SELECT 1 AS id, 'a' AS name",
                  "destinationTable": {
                    "projectId": "test-project",
                    "datasetId": "_anon_dataset",
                    "tableId": "anon_table"
                  }
                }
              },
              "statistics": {
                "query": {
                  "statementType": "SELECT",
                  "schema": {
                    "fields": [
                      {"name": "id", "type": "INTEGER", "mode": "NULLABLE"},
                      {"name": "name", "type": "STRING", "mode": "NULLABLE"}
                    ]
                  }
                }
              }
            }
            """;

    @Test
    void testSelectQueryUsesSingleDryRunForDestinationTableAndSchema()
    {
        RecordingHttpTransport transport = new RecordingHttpTransport(_ -> StubResponse.ok(SELECT_JOB_RESPONSE));
        QueryFunction queryFunction = createQueryFunction(transport);

        TableFunctionAnalysis analysis = analyze(queryFunction, "SELECT 1 AS id, 'a' AS name");

        List<String> postBodies = transport.jobInsertRequestBodies();
        assertThat(postBodies).hasSize(2);
        assertThat(postBodies.get(0))
                .contains("\"dryRun\":true")
                .doesNotContain("\"destinationTable\"");
        assertThat(postBodies.get(1))
                .contains("\"dryRun\":true")
                .contains("\"destinationTable\"")
                .contains(TEMP_TABLE_PREFIX);

        assertThat(analysis.getReturnedType()).contains(new Descriptor(ImmutableList.of(
                new Descriptor.Field("id", Optional.of(BIGINT)),
                new Descriptor.Field("name", Optional.of(VARCHAR)))));

        QueryHandle handle = (QueryHandle) analysis.getHandle();
        BigQueryTableHandle tableHandle = (BigQueryTableHandle) handle.getTableHandle();
        assertThat(tableHandle.relationHandle().isUseStorageApi()).isTrue();
    }

    @Test
    void testSelectWithDuplicateColumnNamesDisablesStorageApi()
    {
        RecordingHttpTransport transport = new RecordingHttpTransport(request -> {
            if (!"POST".equals(request.method())) {
                return StubResponse.error(404, "notFound", "Not found: Job");
            }
            if (request.body().contains("\"destinationTable\"")) {
                return StubResponse.error(400, "invalidQuery", "Duplicate column names in the result are not supported when a destination table is present.");
            }
            return StubResponse.ok(SELECT_JOB_RESPONSE);
        });
        QueryFunction queryFunction = createQueryFunction(transport);

        TableFunctionAnalysis analysis = analyze(queryFunction, "SELECT 1 AS id, 2 AS id");

        assertThat(transport.jobInsertRequestBodies()).hasSize(2);
        QueryHandle handle = (QueryHandle) analysis.getHandle();
        BigQueryTableHandle tableHandle = (BigQueryTableHandle) handle.getTableHandle();
        assertThat(tableHandle.relationHandle().isUseStorageApi()).isFalse();
    }

    @Test
    void testNonSelectStatementRejectedInSingleDryRun()
    {
        String createTableResponseWithoutDestinationTable =
                """
                {
                  "kind": "bigquery#job",
                  "jobReference": {
                    "projectId": "test-project",
                    "jobId": "dry_run_create"
                  },
                  "configuration": {
                    "dryRun": true,
                    "query": {
                      "query": "CREATE TABLE test.t(n INT64)"
                    }
                  },
                  "statistics": {
                    "query": {
                      "statementType": "CREATE_TABLE"
                    }
                  }
                }
                """;
        RecordingHttpTransport createTransport = new RecordingHttpTransport(_ -> StubResponse.ok(createTableResponseWithoutDestinationTable));
        QueryFunction createQueryFunction = createQueryFunction(createTransport);

        assertThatThrownBy(() -> analyze(createQueryFunction, "CREATE TABLE test.t(n INT64)"))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Unsupported statement type: CREATE_TABLE")
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(BIGQUERY_INVALID_STATEMENT.toErrorCode());
        assertThat(createTransport.jobInsertRequestBodies()).hasSize(1);

        String insertResponse =
                """
                {
                  "kind": "bigquery#job",
                  "jobReference": {
                    "projectId": "test-project",
                    "jobId": "dry_run_insert"
                  },
                  "configuration": {
                    "dryRun": true,
                    "query": {
                      "query": "INSERT INTO test.t VALUES (1)",
                      "destinationTable": {
                        "projectId": "test-project",
                        "datasetId": "test",
                        "tableId": "t"
                      }
                    }
                  },
                  "statistics": {
                    "query": {
                      "statementType": "INSERT"
                    }
                  }
                }
                """;
        RecordingHttpTransport insertTransport = new RecordingHttpTransport(_ -> StubResponse.ok(insertResponse));
        QueryFunction insertQueryFunction = createQueryFunction(insertTransport);

        assertThatThrownBy(() -> analyze(insertQueryFunction, "INSERT INTO test.t VALUES (1)"))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Unsupported statement type: INSERT")
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(BIGQUERY_INVALID_STATEMENT.toErrorCode());
        assertThat(insertTransport.jobInsertRequestBodies()).hasSize(1);
    }

    @Test
    void testInvalidSqlFailsInSingleDryRun()
    {
        RecordingHttpTransport transport = new RecordingHttpTransport(
                _ -> StubResponse.error(400, "invalidQuery", "Syntax error: Unexpected identifier \"some\""));
        QueryFunction queryFunction = createQueryFunction(transport);

        assertThatThrownBy(() -> analyze(queryFunction, "some wrong syntax"))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Failed to dry-run query")
                .hasMessageContaining("reason: invalidQuery")
                .hasMessageContaining("Syntax error: Unexpected identifier")
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(BIGQUERY_INVALID_STATEMENT.toErrorCode());
        assertThat(transport.jobInsertRequestBodies()).hasSize(1);
    }

    @Test
    void testTransientDryRunErrorIsRetried()
    {
        AtomicInteger postAttempts = new AtomicInteger();
        RecordingHttpTransport transport = new RecordingHttpTransport(request -> {
            if (!"POST".equals(request.method())) {
                return StubResponse.error(404, "notFound", "Not found: Job");
            }
            if (postAttempts.incrementAndGet() == 1) {
                return StubResponse.error(503, "backendError", "Service unavailable");
            }
            return StubResponse.ok(SELECT_JOB_RESPONSE);
        });
        QueryFunction queryFunction = createQueryFunction(transport);

        TableFunctionAnalysis analysis = analyze(queryFunction, "SELECT 1 AS id, 'a' AS name");

        // 2 POST calls for retried dryRunQuery + 1 POST call for useStorageApi
        assertThat(transport.jobInsertRequestBodies()).hasSize(3);
        assertThat(analysis.getReturnedType()).isPresent();
    }

    private static TableFunctionAnalysis analyze(QueryFunction queryFunction, String sql)
    {
        return queryFunction.analyze(
                TestingConnectorSession.SESSION,
                new BigQueryTransactionHandle(),
                ImmutableMap.of("QUERY", new ScalarArgument(VARCHAR, utf8Slice(sql))),
                null);
    }

    private static QueryFunction createQueryFunction(HttpTransport transport)
    {
        BigQuery bigQuery = BigQueryOptions.newBuilder()
                .setProjectId("test-project")
                .setCredentials(NoCredentials.getInstance())
                .setRetrySettings(RetrySettings.newBuilder().setMaxAttempts(1).build())
                .setTransportOptions(HttpTransportOptions.newBuilder()
                        .setHttpTransportFactory(() -> transport)
                        .build())
                .build()
                .getService();

        BigQueryConfig config = new BigQueryConfig();
        BigQueryTypeManager typeManager = new BigQueryTypeManager(TESTING_TYPE_MANAGER);
        BigQueryClientFactory clientFactory = new BigQueryClientFactory(
                new SingletonIdentityCacheMapping(),
                typeManager,
                config,
                new ViewMaterializationCache(config),
                new BigQueryLabelFactory("", new FormatInterpolator<>("", SessionInterpolatedValues.values())),
                ImmutableSet.of())
        {
            @Override
            protected BigQuery createBigQuery(ConnectorSession session)
            {
                return bigQuery;
            }
        };
        return new QueryFunction(clientFactory, typeManager);
    }

    private record RecordedRequest(String method, String url, String body) {}

    private record StubResponse(int statusCode, String body)
    {
        static StubResponse ok(String body)
        {
            return new StubResponse(200, body);
        }

        static StubResponse error(int statusCode, String reason, String message)
        {
            String escapedMessage = message.replace("\"", "\\\"");
            String body =
                    """
                    {
                      "error": {
                        "code": %d,
                        "message": "%s",
                        "errors": [
                          {
                            "message": "%s",
                            "domain": "global",
                            "reason": "%s"
                          }
                        ]
                      }
                    }
                    """.formatted(statusCode, escapedMessage, escapedMessage, reason);
            return new StubResponse(statusCode, body);
        }
    }

    private static final class RecordingHttpTransport
            extends HttpTransport
    {
        private final Function<RecordedRequest, StubResponse> handler;
        private final List<RecordedRequest> requests = new ArrayList<>();

        private RecordingHttpTransport(Function<RecordedRequest, StubResponse> handler)
        {
            this.handler = handler;
        }

        List<String> jobInsertRequestBodies()
        {
            return requests.stream()
                    .filter(request -> "POST".equals(request.method()) && request.url().contains("/jobs"))
                    .map(RecordedRequest::body)
                    .collect(toImmutableList());
        }

        @Override
        protected LowLevelHttpRequest buildRequest(String method, String url)
        {
            return new LowLevelHttpRequest()
            {
                @Override
                public void addHeader(String name, String value) {}

                @Override
                public LowLevelHttpResponse execute()
                        throws IOException
                {
                    String requestBody = readRequestBody(this);
                    RecordedRequest recordedRequest = new RecordedRequest(method, url, requestBody);
                    requests.add(recordedRequest);
                    StubResponse response = handler.apply(recordedRequest);
                    byte[] responseBytes = response.body().getBytes(UTF_8);
                    return new LowLevelHttpResponse()
                    {
                        @Override
                        public InputStream getContent()
                        {
                            return new ByteArrayInputStream(responseBytes);
                        }

                        @Override
                        public String getContentEncoding()
                        {
                            return null;
                        }

                        @Override
                        public long getContentLength()
                        {
                            return responseBytes.length;
                        }

                        @Override
                        public String getContentType()
                        {
                            return "application/json; charset=UTF-8";
                        }

                        @Override
                        public String getStatusLine()
                        {
                            return "HTTP/1.1 " + response.statusCode();
                        }

                        @Override
                        public int getStatusCode()
                        {
                            return response.statusCode();
                        }

                        @Override
                        public String getReasonPhrase()
                        {
                            return response.statusCode() == 200 ? "OK" : "Error";
                        }

                        @Override
                        public int getHeaderCount()
                        {
                            return 1;
                        }

                        @Override
                        public String getHeaderName(int index)
                        {
                            if (index == 0) {
                                return "Content-Type";
                            }
                            throw new IndexOutOfBoundsException(index);
                        }

                        @Override
                        public String getHeaderValue(int index)
                        {
                            if (index == 0) {
                                return "application/json; charset=UTF-8";
                            }
                            throw new IndexOutOfBoundsException(index);
                        }
                    };
                }
            };
        }

        private static String readRequestBody(LowLevelHttpRequest request)
                throws IOException
        {
            if (request.getStreamingContent() == null) {
                return "";
            }
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            request.getStreamingContent().writeTo(output);
            byte[] rawBytes = output.toByteArray();
            if ("gzip".equalsIgnoreCase(request.getContentEncoding())) {
                try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(rawBytes))) {
                    return new String(gzip.readAllBytes(), UTF_8);
                }
            }
            return new String(rawBytes, UTF_8);
        }
    }
}
