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
package io.trino.client;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import jakarta.annotation.Nullable;
import okhttp3.Call;
import okhttp3.HttpUrl;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;

import java.io.IOException;
import java.net.URI;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Tells the server which messages of a result stream have arrived, so that it does not have to keep them, and that the
 * client is still there.
 * <p>
 * Nothing waits for an acknowledgement. It shares the connection of the stream with HTTP/2, and uses another one from the
 * pool with HTTP/1.1. One that fails is not repeated, because the next one includes it.
 */
final class ResultStreamAcknowledger
{
    // The server holds back new messages when it waits for 16 MB
    private static final long MAX_UNACKNOWLEDGED_BYTES = 4L * 1024 * 1024;
    private static final long INTERVAL_NANOS = SECONDS.toNanos(2);

    // The threads of the HTTP client would keep the application from exiting for a minute
    private static final Executor EXECUTOR = newCachedThreadPool(
            new ThreadFactoryBuilder().setNameFormat("trino-result-stream-ack-%s").setDaemon(true).build());

    private final Call.Factory httpCallFactory;
    private final Function<URI, Request.Builder> requestFactory;
    private final AtomicBoolean sending = new AtomicBoolean();

    // Only used by the thread that reads the stream
    @Nullable
    private URI lastMessage;
    private long unacknowledgedBytes;
    private long lastSentNanos = System.nanoTime();

    public ResultStreamAcknowledger(Call.Factory httpCallFactory, Function<URI, Request.Builder> requestFactory)
    {
        this.httpCallFactory = requireNonNull(httpCallFactory, "httpCallFactory is null");
        this.requestFactory = requireNonNull(requestFactory, "requestFactory is null");
    }

    /**
     * The client has a message, and does not need to get it again.
     *
     * @param uri where the message is available, or null for the first message of a query, which has no known URI
     * @param last whether no other message follows
     */
    public void messageReceived(@Nullable URI uri, long bytes, boolean last)
    {
        unacknowledgedBytes += bytes;
        if (uri != null) {
            lastMessage = uri;
        }
        if (last && lastMessage != null) {
            send();
            return;
        }
        acknowledgeIfDue();
    }

    /**
     * Called whenever something arrives.
     */
    public void acknowledgeIfDue()
    {
        if (lastMessage == null) {
            return;
        }
        boolean due = unacknowledgedBytes >= MAX_UNACKNOWLEDGED_BYTES || System.nanoTime() - lastSentNanos >= INTERVAL_NANOS;
        if (due && !sending.get()) {
            send();
        }
    }

    private void send()
    {
        unacknowledgedBytes = 0;
        lastSentNanos = System.nanoTime();

        HttpUrl url = requireNonNull(HttpUrl.get(lastMessage), "last message is not an HTTP URL").newBuilder()
                .addPathSegment("ack")
                .build();
        Request request = requestFactory.apply(url.uri())
                .post(RequestBody.create(new byte[0]))
                .build();
        sending.set(true);
        EXECUTOR.execute(() -> {
            try (Response ignored = httpCallFactory.newCall(request).execute()) {
                // the response has no content
            }
            catch (IOException | RuntimeException ignored) {
                // the next one includes this one
            }
            finally {
                sending.set(false);
            }
        });
    }
}
