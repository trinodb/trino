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
package io.trino.cli;

import com.google.common.collect.ImmutableList;
import io.trino.client.ErrorLocation;
import io.trino.client.QueryError;
import io.trino.client.QueryResults;
import io.trino.client.StatementStats;
import io.trino.client.TrinoJsonCodec;
import io.trino.jdbc.TrinoSqlException;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.junit5.StartStop;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.OptionalDouble;
import java.util.OptionalLong;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static io.trino.cli.TestQueryRunner.createConnectionFactory;
import static io.trino.cli.Trino.createCommandLineWithoutConfig;
import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestAgentErrors
{
    private static final TrinoJsonCodec<QueryResults> QUERY_RESULTS_CODEC = jsonCodec(QueryResults.class);

    @StartStop
    private final MockWebServer server = new MockWebServer();

    @Test
    public void testQueryFailure()
            throws Exception
    {
        QueryError error = new QueryError(
                "line 1:8: Column 'x' cannot be resolved",
                "42000",
                47,
                "COLUMN_NOT_FOUND",
                "USER_ERROR",
                new ErrorLocation(1, 8),
                null);

        assertThat(AgentErrors.queryFailure(queryFailure(error))).isEqualTo("" +
                "{\"type\":\"error\",\"query_id\":\"q1\",\"error_name\":\"COLUMN_NOT_FOUND\",\"error_type\":\"USER_ERROR\"," +
                "\"error_code\":47,\"sql_state\":\"42000\",\"message\":\"line 1:8: Column 'x' cannot be resolved\"," +
                "\"location\":{\"line\":1,\"column\":8}}");
    }

    @Test
    public void testQueryFailureWithoutOptionalFields()
            throws Exception
    {
        QueryError error = new QueryError("failed", null, 65536, null, null, null, null);

        assertThat(AgentErrors.queryFailure(queryFailure(error))).isEqualTo("{\"type\":\"error\",\"query_id\":\"q1\",\"error_code\":65536,\"message\":\"failed\"}");
    }

    @Test
    public void testMessageIsOneLine()
    {
        String json = AgentErrors.message("first \"line\"\nsecond\tline\\");

        assertThat(json).isEqualTo("{\"type\":\"error\",\"message\":\"first \\\"line\\\"\\nsecond\\tline\\\\\"}");
        assertThat(json).doesNotContain("\n");
    }

    @Test
    public void testQueryMessage()
    {
        assertThat(AgentErrors.queryMessage("q1", "Query aborted by user"))
                .isEqualTo("{\"type\":\"error\",\"query_id\":\"q1\",\"message\":\"Query aborted by user\"}");
    }

    @Test
    public void testException()
            throws Exception
    {
        assertThat(AgentErrors.exception(new RuntimeException("boom"))).isEqualTo("{\"type\":\"error\",\"message\":\"boom\"}");
        assertThat(AgentErrors.exception(new IllegalStateException())).isEqualTo("{\"type\":\"error\",\"message\":\"java.lang.IllegalStateException\"}");
        assertThat(AgentErrors.exception(new SQLException("boom", "08001", 17))).isEqualTo("{\"type\":\"error\",\"error_code\":17,\"sql_state\":\"08001\",\"message\":\"boom\"}");
        assertThat(AgentErrors.exception(new SQLException("boom", "08001"))).isEqualTo("{\"type\":\"error\",\"sql_state\":\"08001\",\"message\":\"boom\"}");
        assertThat(AgentErrors.exception(queryFailure(new QueryError("failed", null, 0, null, null, null, null))))
                .isEqualTo("{\"type\":\"error\",\"query_id\":\"q1\",\"error_code\":0,\"message\":\"failed\"}");
        assertThat(AgentErrors.exception(new SQLException())).isEqualTo("{\"type\":\"error\",\"message\":\"java.sql.SQLException\"}");
        assertThat(AgentErrors.exception(queryFailure(new QueryError("failed", null, 65536, null, null, null, null))))
                .isEqualTo("{\"type\":\"error\",\"query_id\":\"q1\",\"error_code\":65536,\"message\":\"failed\"}");
    }

    @Test
    public void testCliErrorWithoutMessage()
    {
        SQLException failure = new SQLException();
        assertThat(Trino.formatCliErrorMessage(failure, Theme.NONE, false)).isEqualTo("java.sql.SQLException");
        assertThat(Trino.formatCliErrorMessage(failure, Theme.NONE, true))
                .startsWith("java.sql.SQLException\n\tat ")
                .containsOnlyOnce("java.sql.SQLException");
    }

    @Test
    public void testCliErrorsAreJsonInAgentMode()
    {
        assertThat(runWithConflictingOptions("--agent"))
                .isEqualTo("{\"type\":\"error\",\"message\":\"both --execute and --file specified\"}\n");
    }

    @Test
    public void testCliErrorsArePlainTextWithoutAgentMode()
    {
        assertThat(runWithConflictingOptions("--no-agent"))
                .contains("both --execute and --file specified")
                .doesNotContain("\"type\"");
    }

    // the driver reports a failure of a query only with an exception that it creates
    private TrinoSqlException queryFailure(QueryError error)
            throws SQLException
    {
        QueryResults results = new QueryResults(
                "q1",
                server.url("/query.html?q1").uri(),
                null,
                null,
                null,
                null,
                StatementStats.builder()
                        .setState("FAILED")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                error,
                ImmutableList.of(),
                null,
                OptionalLong.empty());
        server.enqueue(new MockResponse.Builder()
                .addHeader(CONTENT_TYPE, "application/json")
                .body(QUERY_RESULTS_CODEC.toJson(results))
                .build());
        try (ConnectionFactory connectionFactory = createConnectionFactory(server, false);
                Connection connection = connectionFactory.openConnection();
                Statement statement = connection.createStatement()) {
            return catchThrowableOfType(TrinoSqlException.class, () -> statement.execute("SELECT x"));
        }
    }

    private static String runWithConflictingOptions(String agentOption)
    {
        // the error is written to the writer of the command line, and not to the process wide System.err
        StringWriter err = new StringWriter();
        int exitCode = createCommandLineWithoutConfig(new Console())
                .setErr(new PrintWriter(err))
                .execute(agentOption, "--execute=select 1", "--file=query.sql");
        assertThat(exitCode).isEqualTo(1);
        return err.toString();
    }
}
