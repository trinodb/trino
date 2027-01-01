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
package io.trino.server.protocol;

import com.google.common.collect.ImmutableListMultimap;
import com.google.inject.Inject;
import io.airlift.units.Duration;
import io.trino.client.QueryResults;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.server.ExternalUriInfo;
import io.trino.server.protocol.ResultStreamMessages.Message;
import io.trino.spi.QueryId;
import jakarta.annotation.PreDestroy;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.trino.client.ResultStreamFormat.COMPRESSION_PARAMETER;
import static io.trino.client.ResultStreamFormat.RESULT_STREAM;
import static io.trino.client.ResultStreamFormat.VERSION;
import static io.trino.client.ResultStreamFormat.VERSION_PARAMETER;
import static io.trino.server.protocol.Slug.Context.EXECUTING_QUERY;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/// Sends the result of a query as one response, in the [io.trino.client.ResultStreamFormat].
///
/// A stream follows the same steps as a client of the JSON protocol, from the queued query to its last result, but
/// without a request for each step.
public class ResultStreams
{
    /// What resources produce for a stream. A client that accepts anything gets JSON.
    public static final String PRODUCES_RESULT_STREAM = RESULT_STREAM + ";qs=0.5";

    private static final MediaType RESPONSE_TYPE = new MediaType("application", RESULT_STREAM.substring("application/".length()), Map.of(VERSION_PARAMETER, VERSION));

    /// How long a small message waits for the next one, so that a short result takes one packet.
    private static final Duration FLUSH_DELAY = new Duration(2, MILLISECONDS);

    private final ExecutingQueries queries;
    private final ResultsHeaders resultsHeaders;
    private final JsonMapper mapper;
    private final ExecutorService executor = newThreadPerTaskExecutor(virtualThreadsNamed("result-stream#v%s"));

    @Inject
    public ResultStreams(ExecutingQueries queries, ResultsHeaders resultsHeaders, JsonMapper mapper)
    {
        this.queries = requireNonNull(queries, "queries is null");
        this.resultsHeaders = requireNonNull(resultsHeaders, "resultsHeaders is null");
        this.mapper = requireNonNull(mapper, "mapper is null");
    }

    @PreDestroy
    public void stop()
    {
        executor.shutdownNow();
    }

    /// The compression for a client that reads this version of the format. Other clients get JSON.
    public static Optional<Compression> acceptedCompression(HttpHeaders headers)
    {
        return headers.getAcceptableMediaTypes().stream()
                .filter(type -> RESULT_STREAM.equals(type.getType() + "/" + type.getSubtype()))
                .map(MediaType::getParameters)
                .filter(parameters -> VERSION.equals(parameters.get(VERSION_PARAMETER)))
                .map(parameters -> parseCompression(parameters.get(COMPRESSION_PARAMETER)))
                .findFirst();
    }

    private static Compression parseCompression(String value)
    {
        return switch (value) {
            case "lz4" -> Compression.LZ4;
            case "zstd" -> Compression.ZSTD;
            case null, default -> Compression.NONE;
        };
    }

    public void respond(AsyncResponse asyncResponse, StreamWriter writer)
    {
        StreamingOutput entity = output -> writer.writeTo(new ResultStreamOutput(output));
        executor.execute(() -> asyncResponse.resume(Response.ok(entity, RESPONSE_TYPE)
                // the frames are already compressed
                .encoding("identity")
                // ask proxies not to hold back messages
                .header("X-Accel-Buffering", "no")
                .build()));
    }

    /// Writes the status of a query that is not executing yet.
    public void writeStatus(QueryResults results, ResultStreamOutput output)
            throws IOException
    {
        output.write(new ResultStreamEncoder(mapper, Compression.NONE).encodeResult(results, ImmutableListMultimap.of()));
        output.flush();
    }

    /// Writes the results of a query that is dispatched to this coordinator, from the first one. Returns false if that is
    /// no longer available, which can only happen when the client repeats its request.
    public boolean writeResults(QueryId queryId, Slug slug, Compression compression, ExternalUriInfo externalUriInfo, ResultStreamOutput output)
            throws IOException
    {
        Query query = queries.getQuery(queryId, slug.makeSlug(EXECUTING_QUERY, 0), 0);
        if (!getMessages(query, compression).isAvailable(0)) {
            return false;
        }
        writeResults(query, 0, compression, externalUriInfo, output);
        return true;
    }

    void writeResults(Query query, long firstToken, Compression compression, ExternalUriInfo externalUriInfo, ResultStreamOutput output)
            throws IOException
    {
        ResultStreamMessages messages = getMessages(query, compression);
        long token = firstToken;
        while (true) {
            Optional<Message> message = Optional.empty();
            if (output.isFlushNeeded()) {
                message = messages.next(token, externalUriInfo, FLUSH_DELAY, false);
            }
            if (message.isEmpty()) {
                output.flush();
                message = messages.next(token, externalUriInfo, output.statusWait(), true);
            }
            if (message.isEmpty()) {
                continue;
            }
            output.write(message.get().bytes());
            if (message.get().nextToken().isEmpty()) {
                return;
            }
            token = message.get().nextToken().orElseThrow();
        }
    }

    ResultStreamMessages getMessages(Query query, Compression compression)
    {
        return query.getMessages(() -> new ResultStreamMessages(query, new ResultStreamEncoder(mapper, compression), resultsHeaders::get));
    }

    public interface StreamWriter
    {
        void writeTo(ResultStreamOutput output)
                throws IOException;
    }
}
