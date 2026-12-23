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

/**
 * Fetches the pages of one output buffer of a remote task with requests that the exchange client
 * schedules.
 */
public interface PullPageBufferClient
        extends PageBufferClient
{
    /**
     * For each request, the addPages method will be called zero or more times, followed by
     * either requestComplete or clientFinished (if buffer complete). If the client is closed,
     * requestComplete or clientFinished may never be called.
     * <p>
     * <b>NOTE:</b> Implementations of this interface are not allowed to perform
     * blocking operations.
     */
    interface ClientCallback
            extends PageBufferClient.ClientCallback
    {
        void requestComplete(PullPageBufferClient client);
    }

    void scheduleRequest();

    /// Whether every page was received, so the next request only releases the remote buffer.
    boolean isCompleted();

    long getAverageRequestSizeInBytes();
}
