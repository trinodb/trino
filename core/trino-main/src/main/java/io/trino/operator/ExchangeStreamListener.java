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

import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProducerFrameListener;

/**
 * Receives the events of one exchange stream in order: {@link #onOpen} once the producer accepts
 * the stream, then the producer's frames, and finally {@link #onError} when the stream ends for
 * any reason other than a cancel. Calls must not block, since they run on the transport's threads.
 */
interface ExchangeStreamListener
        extends ProducerFrameListener
{
    /**
     * The producer accepted the stream, and serves it from the task with this instance id. The
     * producer writes a frame at least every keepalive interval, and ends a stream whose client
     * sends nothing for three intervals.
     */
    void onOpen(String taskInstanceId, long keepAliveIntervalMillis);

    /**
     * The stream failed to open, broke, or ended. A stream the producer ends after its last frame
     * reports an {@link java.io.EOFException}. No events follow.
     */
    void onError(Throwable failure);
}
