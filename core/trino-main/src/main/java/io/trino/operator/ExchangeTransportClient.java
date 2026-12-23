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
package io.trino.operator;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.Duration;

import java.io.Closeable;
import java.net.URI;

/**
 * Opens exchange streams to the output buffers of remote tasks. A stream carries the pages of one
 * output buffer to the client, and the client's credit and acknowledgements to the producer.
 *
 * @see io.trino.execution.buffer.ExchangeStreamFrames
 */
interface ExchangeTransportClient
        extends Closeable
{
    /**
     * Opens a stream of the output buffer whose results are at the location, starting at the
     * resume sequence id. Never blocks; the listener learns whether the stream opened. The listener
     * may be called before this method returns, and from any thread, but never concurrently.
     *
     * @param nodeInstanceId the instance of the node the client expects to serve the buffer
     */
    ExchangeStream openStream(URI location, String nodeInstanceId, long resumeSequenceId, ExchangeStreamListener listener);

    /**
     * Destroys the output buffer whose results are at the location, without a stream. Used once
     * the client is done with the buffer, so the buffer is released even when the stream is broken
     * or its {@code CLOSE} frame is lost. Completes once the buffer is destroyed, or the node that
     * had it is gone. Fails with a {@link io.trino.spi.TrinoException} when the node refuses, and
     * with any other exception when the request may be retried.
     */
    ListenableFuture<Void> destroyResults(URI location, String nodeInstanceId);

    /**
     * The idle timeout of a stream, after which the transport fails a stream that is not yet open,
     * or zero for none. The producer of an open stream learns it, and keeps the stream within it.
     */
    Duration idleTimeout();

    /**
     * The longest the client waits for a stream to open, which the idle timeout may not bound.
     */
    Duration openTimeout();

    /**
     * The largest page the client accepts on a stream, which also bounds a batch of several pages.
     */
    int maxPageBytes();

    @Override
    void close();
}
