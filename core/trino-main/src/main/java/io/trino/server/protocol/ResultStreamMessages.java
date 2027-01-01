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

import com.google.common.collect.ListMultimap;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.client.QueryResults;
import io.trino.server.ExternalUriInfo;
import io.trino.server.GoneException;
import jakarta.ws.rs.NotFoundException;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// The messages of a query's result stream, in order.
///
/// A message is known by the token of its first result, which is the token a client requests to get it. The stream
/// runs ahead of the client by what fits in the buffers of the connection. The latest messages are therefore kept, so
/// that a client that lost its connection gets the ones it missed.
@ThreadSafe
final class ResultStreamMessages
{
    private static final long MAX_RETAINED_BYTES = DataSize.of(16, MEGABYTE).toBytes();
    private static final long COMPLETED_RETENTION_NANOS = MINUTES.toNanos(1);

    private final Query query;
    private final ResultStreamEncoder encoder;
    private final Function<QueryResultsResponse, ListMultimap<String, String>> headers;

    @GuardedBy("this")
    private final Deque<Message> messages = new ArrayDeque<>();
    @GuardedBy("this")
    private long retainedBytes;
    /// The token of the message that comes after the messages created so far.
    @GuardedBy("this")
    private OptionalLong nextMessage = OptionalLong.empty();
    /// The token of the next result to fetch, which can already be past the start of the next message.
    @GuardedBy("this")
    private long nextResult;

    private volatile boolean complete;
    private volatile long lastUsedNanos = System.nanoTime();

    public ResultStreamMessages(Query query, ResultStreamEncoder encoder, Function<QueryResultsResponse, ListMultimap<String, String>> headers)
    {
        this.query = requireNonNull(query, "query is null");
        this.encoder = requireNonNull(encoder, "encoder is null");
        this.headers = requireNonNull(headers, "headers is null");
    }

    /// Fails if the client can not get the message for a token, because it is no longer kept or does not exist.
    public synchronized void checkAvailable(long token)
    {
        if (complete || nextMessage.isPresent()) {
            findMessage(token);
        }
    }

    public boolean isAvailable(long token)
    {
        try {
            checkAvailable(token);
            return true;
        }
        catch (GoneException _) {
            return false;
        }
    }

    /// Waits for the message with the token. A message without rows is only created when the query has finished, or if
    /// a status is due when the wait is over.
    public synchronized Optional<Message> next(long token, ExternalUriInfo externalUriInfo, Duration wait, boolean statusDue)
    {
        lastUsedNanos = System.nanoTime();
        if (nextMessage.isEmpty() && !complete) {
            nextMessage = OptionalLong.of(token);
            nextResult = token;
        }
        Optional<Message> existing = findMessage(token);
        if (existing.isPresent()) {
            return existing;
        }

        long deadline = System.nanoTime() + wait.roundTo(NANOSECONDS);
        for (int emptyResults = 0; ; emptyResults++) {
            pause(emptyResults);
            Duration remaining = new Duration(max(0, deadline - System.nanoTime()), NANOSECONDS);
            QueryResultsResponse response = getFutureValue(query.waitForResults(nextResult, externalUriInfo, remaining));
            QueryResults results = response.queryResults();
            boolean finished = results.getNextUri() == null;
            if (!finished) {
                nextResult++;
            }

            boolean waitOver = System.nanoTime() - deadline >= 0;
            if (results.getData() != null || finished || (waitOver && statusDue)) {
                Optional<byte[]> encoded = encode(response);
                if (encoded.isPresent()) {
                    OptionalLong nextToken = OptionalLong.empty();
                    if (!finished) {
                        nextToken = OptionalLong.of(nextResult);
                    }
                    return Optional.of(addMessage(new Message(token, nextToken, encoded.get())));
                }
            }
            if (waitOver) {
                return Optional.empty();
            }
        }
    }

    @GuardedBy("this")
    private Optional<Message> findMessage(long token)
    {
        for (Message message : messages) {
            if (message.token() == token) {
                return Optional.of(message);
            }
        }
        if (nextMessage.isPresent() && nextMessage.orElseThrow() == token) {
            return Optional.empty();
        }
        if (nextMessage.isPresent() && token > nextMessage.orElseThrow()) {
            throw new NotFoundException();
        }
        throw new GoneException();
    }

    /// Returns nothing if the rows can not be encoded. The query has then failed, and a later result has the error.
    private Optional<byte[]> encode(QueryResultsResponse response)
    {
        QueryResults results = response.queryResults();
        if (!(results.getData() instanceof JsonBytesQueryData queryData)) {
            return Optional.of(encoder.encodeResult(results, headers.apply(response)));
        }
        QueryResults resultsWithoutRows = new QueryResults(
                results.getId(),
                results.getInfoUri(),
                results.getPartialCancelUri(),
                results.getNextUri(),
                results.getColumns(),
                null,
                results.getStats(),
                results.getError(),
                results.getWarnings(),
                results.getUpdateType(),
                results.getUpdateCount());
        try {
            return Optional.of(encoder.encodeRows(query.getSession(), query.getOutputColumns(), queryData.getPages(), resultsWithoutRows, headers.apply(response)));
        }
        catch (RuntimeException e) {
            query.handleSerializationException(e);
            if (results.getNextUri() == null) {
                throw e;
            }
            return Optional.empty();
        }
    }

    @GuardedBy("this")
    private Message addMessage(Message message)
    {
        messages.addLast(message);
        retainedBytes += message.bytes().length;
        while (retainedBytes > MAX_RETAINED_BYTES && messages.size() > 1) {
            retainedBytes -= messages.removeFirst().bytes().length;
        }
        nextMessage = message.nextToken();
        lastUsedNanos = System.nanoTime();
        complete = nextMessage.isEmpty();
        return message;
    }

    /// A query without rows to return can have several empty results in a row, for example while it finishes. A JSON
    /// client is slowed down by its requests for them, and the stream has to slow down on its own.
    private static void pause(int emptyResults)
    {
        if (emptyResults < 3) {
            return;
        }
        try {
            MILLISECONDS.sleep(min(emptyResults, 10));
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for query results", e);
        }
    }

    public void releaseExpired(long clientTimeoutNanos)
    {
        long retentionNanos = clientTimeoutNanos;
        if (complete) {
            retentionNanos = COMPLETED_RETENTION_NANOS;
        }
        // nothing holds the lock for long when the messages are not in use
        if (System.nanoTime() - lastUsedNanos > retentionNanos) {
            synchronized (this) {
                messages.clear();
                retainedBytes = 0;
            }
        }
    }

    record Message(long token, OptionalLong nextToken, byte[] bytes)
    {
        Message
        {
            requireNonNull(nextToken, "nextToken is null");
            requireNonNull(bytes, "bytes is null");
        }
    }
}
