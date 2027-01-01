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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ListMultimap;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.client.QueryResults;
import io.trino.server.ExternalUriInfo;
import io.trino.server.GoneException;
import io.trino.spi.Page;
import jakarta.ws.rs.NotFoundException;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.locks.ReentrantLock;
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
/// runs ahead of the client by what fits in the buffers of the connection. Messages are therefore kept, so that a client
/// that lost its connection gets the ones it missed.
///
/// A client that acknowledges messages can always get the ones it did not acknowledge. When it is too far behind, there
/// are no new messages until it catches up. For other clients, only the latest messages are kept.
@ThreadSafe
final class ResultStreamMessages
{
    private static final long MAX_RETAINED_BYTES = DataSize.of(16, MEGABYTE).toBytes();
    private static final long COMPLETED_RETENTION_NANOS = MINUTES.toNanos(1);

    private final Query query;
    private final ResultStreamEncoder encoder;
    private final Function<QueryResultsResponse, ListMultimap<String, String>> headers;
    private final boolean acknowledged;

    /// Held to create a message, which can take as long as the query. It is fair, because a stream whose client is gone
    /// would otherwise keep out the one that replaces it. Everything else must not wait for it.
    private final ReentrantLock creation = new ReentrantLock(true);
    /// The token of the next result to fetch, which can already be past the start of the next message.
    @GuardedBy("creation")
    private long nextResult;

    @GuardedBy("this")
    private final Deque<Message> messages = new ArrayDeque<>();
    @GuardedBy("this")
    private long retainedBytes;
    /// The token of the message that comes after the messages created so far.
    @GuardedBy("this")
    private OptionalLong nextMessage = OptionalLong.empty();
    @GuardedBy("this")
    private boolean complete;
    @GuardedBy("this")
    private long lastUsedNanos = System.nanoTime();

    public ResultStreamMessages(Query query, ResultStreamEncoder encoder, Function<QueryResultsResponse, ListMultimap<String, String>> headers, boolean acknowledged)
    {
        this.query = requireNonNull(query, "query is null");
        this.encoder = requireNonNull(encoder, "encoder is null");
        this.headers = requireNonNull(headers, "headers is null");
        this.acknowledged = acknowledged;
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
    /// a status is due when the wait is over. There is none at all while the client is too far behind.
    public Optional<Message> next(long token, ExternalUriInfo externalUriInfo, Duration wait, boolean statusDue)
    {
        if (!acknowledged) {
            recordUse();
        }
        long deadline = System.nanoTime() + wait.roundTo(NANOSECONDS);
        Optional<Message> existing = findStartedMessage(token);
        if (existing.isPresent()) {
            return existing;
        }

        creation.lock();
        try {
            // another stream for the same client can have created it
            existing = findStartedMessage(token);
            if (existing.isPresent()) {
                return existing;
            }
            if (!waitForAcknowledgement(deadline)) {
                return Optional.empty();
            }
            return createMessage(token, externalUriInfo, deadline, statusDue);
        }
        finally {
            creation.unlock();
        }
    }

    private synchronized Optional<Message> findStartedMessage(long token)
    {
        if (nextMessage.isEmpty() && !complete) {
            return Optional.empty();
        }
        return findMessage(token);
    }

    /// Returns false if the client is still behind at the deadline.
    private synchronized boolean waitForAcknowledgement(long deadline)
    {
        // One message can be larger than the limit. The client can only acknowledge the first one together with the second,
        // because it does not know its token.
        while (acknowledged && retainedBytes >= MAX_RETAINED_BYTES && messages.size() > 1 && !query.isFailed()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return false;
            }
            try {
                NANOSECONDS.timedWait(this, remaining);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for the client", e);
            }
        }
        return true;
    }

    @GuardedBy("creation")
    private Optional<Message> createMessage(long token, ExternalUriInfo externalUriInfo, long deadline, boolean statusDue)
    {
        startMessage(token);
        for (int emptyResults = 0; ; emptyResults++) {
            pause(emptyResults);
            if (!acknowledged) {
                // nothing tells whether the client is still there
                query.recordHeartbeat();
            }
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
                    if (finished) {
                        encoder.release();
                    }
                    else {
                        nextToken = OptionalLong.of(nextResult);
                    }
                    Message message = new Message(token, nextToken, encoded.get());
                    addMessage(message);
                    return Optional.of(message);
                }
            }
            if (waitOver) {
                return Optional.empty();
            }
        }
    }

    @GuardedBy("creation")
    private synchronized void startMessage(long token)
    {
        if (nextMessage.isEmpty()) {
            nextMessage = OptionalLong.of(token);
            nextResult = token;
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
        List<Page> pages;
        if (results.getData() instanceof JsonBytesQueryData queryData) {
            pages = queryData.getPages();
        }
        else if (isEmptyResult(results) && encoder.needsSchema()) {
            pages = ImmutableList.of();
        }
        else {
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
            return Optional.of(encoder.encodeRows(query.getSession(), query.getOutputColumns(), pages, resultsWithoutRows, headers.apply(response)));
        }
        catch (RuntimeException e) {
            query.handleSerializationException(e);
            if (results.getNextUri() == null) {
                throw e;
            }
            return Optional.empty();
        }
    }

    /// Whether this is the last result of a query with columns, and has no rows.
    private static boolean isEmptyResult(QueryResults results)
    {
        return results.getNextUri() == null && results.getError() == null && results.getColumns() != null && results.getData() == null;
    }

    private synchronized void addMessage(Message message)
    {
        messages.addLast(message);
        retainedBytes += message.bytes().length;
        while (!acknowledged && retainedBytes > MAX_RETAINED_BYTES && messages.size() > 1) {
            removeFirstMessage();
        }
        nextMessage = message.nextToken();
        complete = nextMessage.isEmpty();
        if (!acknowledged) {
            recordUse();
        }
    }

    @GuardedBy("this")
    private void removeFirstMessage()
    {
        retainedBytes -= messages.removeFirst().bytes().length;
    }

    /// The client has the message with this token, and the ones before it.
    public synchronized void acknowledge(long token)
    {
        recordUse();
        while (!messages.isEmpty() && messages.getFirst().token() <= token) {
            removeFirstMessage();
        }
        notifyAll();
    }

    /// Keeps the messages for longer. The client did something, or is assumed to be there.
    public synchronized void recordUse()
    {
        lastUsedNanos = System.nanoTime();
    }

    public synchronized long getRetainedBytes()
    {
        return retainedBytes;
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

    /// Frees the messages of a client that is gone, or has everything but does not acknowledge it.
    public synchronized void releaseExpired(long clientTimeoutNanos)
    {
        long retentionNanos = clientTimeoutNanos;
        if (complete && !acknowledged) {
            retentionNanos = COMPLETED_RETENTION_NANOS;
        }
        if (System.nanoTime() - lastUsedNanos > retentionNanos) {
            messages.clear();
            retainedBytes = 0;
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
