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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import io.trino.jdbc.TrinoSqlException;
import io.trino.jdbc.TrinoSqlException.ErrorLocation;

import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.sql.SQLException;
import java.util.Optional;

/**
 * Formats errors as a single line of JSON for programs that read the standard error of the CLI.
 */
final class AgentErrors
{
    private static final JsonFactory JSON_FACTORY = JsonPrinter.jsonFactory();

    private AgentErrors() {}

    static String exception(Throwable throwable)
    {
        if (throwable instanceof TrinoSqlException) {
            return queryFailure((TrinoSqlException) throwable);
        }
        String message = throwable.getMessage();
        if (message == null) {
            message = throwable.getClass().getName();
        }
        if (throwable instanceof SQLException) {
            return render(null, message, (SQLException) throwable);
        }
        return message(message);
    }

    static String message(String message)
    {
        return render(null, message, null);
    }

    static String queryMessage(String queryId, String message)
    {
        return render(queryId, message, null);
    }

    static String queryFailure(TrinoSqlException exception)
    {
        return render(exception.getQueryId(), exception.getErrorMessage(), exception);
    }

    private static String render(String queryId, String message, SQLException error)
    {
        StringWriter writer = new StringWriter();
        try (JsonGenerator generator = JSON_FACTORY.createGenerator(writer)) {
            generator.writeStartObject();
            generator.writeStringField("type", "error");
            if (queryId != null) {
                generator.writeStringField("query_id", queryId);
            }
            if (error != null) {
                writeErrorCode(generator, error);
            }
            generator.writeStringField("message", message);
            Optional<ErrorLocation> location = (error instanceof TrinoSqlException) ? ((TrinoSqlException) error).getErrorLocation() : Optional.empty();
            if (location.isPresent()) {
                generator.writeObjectFieldStart("location");
                generator.writeNumberField("line", location.get().getLineNumber());
                generator.writeNumberField("column", location.get().getColumnNumber());
                generator.writeEndObject();
            }
            generator.writeEndObject();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return writer.toString();
    }

    private static void writeErrorCode(JsonGenerator generator, SQLException error)
            throws IOException
    {
        if (error instanceof TrinoSqlException) {
            TrinoSqlException exception = (TrinoSqlException) error;
            if (exception.getErrorName().isPresent()) {
                generator.writeStringField("error_name", exception.getErrorName().get());
            }
            if (exception.getErrorType().isPresent()) {
                generator.writeStringField("error_type", exception.getErrorType().get());
            }
        }
        if (error instanceof TrinoSqlException || error.getErrorCode() != 0) {
            generator.writeNumberField("error_code", error.getErrorCode());
        }
        if (error.getSQLState() != null) {
            generator.writeStringField("sql_state", error.getSQLState());
        }
    }
}
