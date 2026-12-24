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
package io.trino.jdbc;

import com.google.common.collect.ImmutableList;
import io.trino.client.ErrorInfo;
import io.trino.client.ErrorLocation;
import io.trino.client.FailureException;
import io.trino.client.FailureInfo;
import io.trino.client.QueryData;
import io.trino.client.QueryError;
import io.trino.client.QueryResults;
import io.trino.client.StatementStats;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.URI;
import java.util.OptionalDouble;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

public class TestTrinoSqlException
{
    @Test
    public void testSerializationWithServerFailure()
            throws Exception
    {
        ErrorLocation location = new ErrorLocation(1, 8);
        FailureInfo cause = new FailureInfo("cause", "missing", null, ImmutableList.of(), ImmutableList.of(), null, null);
        FailureInfo suppressed = new FailureInfo("suppressed", "cleanup", null, ImmutableList.of(), ImmutableList.of(), null, null);
        FailureInfo failure = new FailureInfo(
                "failure",
                "failed",
                cause,
                ImmutableList.of(suppressed),
                ImmutableList.of("example.Server.run(Server.java:42)"),
                new ErrorInfo(47, "COLUMN_NOT_FOUND", "USER_ERROR"),
                location);
        TrinoSqlException exception = roundTrip(new QueryError("failed", "42000", 47, "COLUMN_NOT_FOUND", "USER_ERROR", location, failure));

        assertThat((Throwable) exception).hasMessage("Query failed (#q1): failed");
        assertThat(exception.getSQLState()).isEqualTo("42000");
        assertThat(exception.getErrorCode()).isEqualTo(47);
        assertThat(exception.getQueryId()).isEqualTo("q1");
        assertThat(exception.getErrorMessage()).isEqualTo("failed");
        assertThat(exception.getErrorName()).contains("COLUMN_NOT_FOUND");
        assertThat(exception.getErrorType()).contains("USER_ERROR");
        assertThat(exception.getErrorLocation()).hasValueSatisfying(value -> {
            assertThat(value.getLineNumber()).isEqualTo(1);
            assertThat(value.getColumnNumber()).isEqualTo(8);
        });
        assertThat(exception.getCause()).isInstanceOfSatisfying(FailureException.class, error -> {
            assertThat(error.getFailureInfo().getType()).isEqualTo("failure");
            assertThat(error.getCause()).hasMessage("missing");
            assertThat(error.getSuppressed()).extracting(Throwable::getMessage).containsExactly("cleanup");
            assertThat(error.getStackTrace()).containsExactly(new StackTraceElement("example.Server", "run", "Server.java", 42));
        });
    }

    @Test
    public void testSerializationWithoutErrorDetails()
            throws Exception
    {
        TrinoSqlException exception = roundTrip(new QueryError(null, null, 65536, null, null, null, null));

        assertThat((Throwable) exception).hasMessage("Query failed (#q1): ").hasNoCause();
        assertThat(exception.getQueryId()).isEqualTo("q1");
        assertThat(exception.getErrorCode()).isEqualTo(65536);
        assertThat(exception.getErrorMessage()).isEmpty();
        assertThat(exception.getErrorName()).isEmpty();
        assertThat(exception.getErrorType()).isEmpty();
        assertThat(exception.getErrorLocation()).isEmpty();
    }

    private static TrinoSqlException roundTrip(QueryError error)
            throws Exception
    {
        QueryResults results = new QueryResults(
                "q1",
                URI.create("http://localhost/query.html?q1"),
                null,
                null,
                null,
                QueryData.NULL,
                StatementStats.builder()
                        .setState("FAILED")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                error,
                ImmutableList.of(),
                null,
                OptionalLong.empty());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(ResultUtils.resultsException(results));
        }
        try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (TrinoSqlException) input.readObject();
        }
    }
}
