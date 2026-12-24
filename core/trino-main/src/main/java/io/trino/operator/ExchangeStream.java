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

import java.nio.ByteBuffer;

/**
 * The client side of an open exchange stream.
 */
interface ExchangeStream
{
    /**
     * Sends a {@code GRANT}, {@code KEEPALIVE} or {@code CLOSE} frame to the producer. Never blocks.
     * A frame waiting to be written is replaced by a newer frame of the same type, since each
     * client frame carries the client's latest totals. Nothing is sent after a {@code CLOSE}, which
     * also ends the request. The buffer must not be modified after the call.
     */
    void sendControl(ByteBuffer frame);

    /**
     * Abandons the stream, leaving the output buffer as it is. Never blocks. The listener may still
     * receive events that were already on their way.
     */
    void cancel();
}
