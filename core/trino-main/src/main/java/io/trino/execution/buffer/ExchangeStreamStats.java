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
package io.trino.execution.buffer;

import io.airlift.stats.CounterStat;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Stats of the exchange streams a worker serves from its task output buffers.
 */
public final class ExchangeStreamStats
{
    /**
     * How a stream ended.
     */
    enum StreamEnd
    {
        COMPLETED,
        CLIENT_CLOSED,
        CLIENT_DISCONNECTED,
        CLIENT_TIMED_OUT,
        REPLACED,
        TASK_FAILED,
        PROTOCOL_VIOLATION,
        FAILED,
    }

    private final AtomicLong activeStreams = new AtomicLong();
    private final CounterStat pagesSent = new CounterStat();
    private final CounterStat bytesSent = new CounterStat();
    private final CounterStat creditStalls = new CounterStat();
    private final CounterStat completedStreams = new CounterStat();
    private final CounterStat clientClosedStreams = new CounterStat();
    private final CounterStat clientDisconnectedStreams = new CounterStat();
    private final CounterStat clientTimedOutStreams = new CounterStat();
    private final CounterStat replacedStreams = new CounterStat();
    private final CounterStat taskFailedStreams = new CounterStat();
    private final CounterStat protocolViolationStreams = new CounterStat();
    private final CounterStat failedStreams = new CounterStat();

    void streamStarted()
    {
        activeStreams.incrementAndGet();
    }

    void streamEnded(StreamEnd end)
    {
        activeStreams.decrementAndGet();
        CounterStat endedStreams = switch (end) {
            case COMPLETED -> completedStreams;
            case CLIENT_CLOSED -> clientClosedStreams;
            case CLIENT_DISCONNECTED -> clientDisconnectedStreams;
            case CLIENT_TIMED_OUT -> clientTimedOutStreams;
            case REPLACED -> replacedStreams;
            case TASK_FAILED -> taskFailedStreams;
            case PROTOCOL_VIOLATION -> protocolViolationStreams;
            case FAILED -> failedStreams;
        };
        endedStreams.update(1);
    }

    void batchSent(int pages, long bytes)
    {
        pagesSent.update(pages);
        bytesSent.update(bytes);
    }

    void creditStalled()
    {
        creditStalls.update(1);
    }

    @Managed(description = "Exchange streams being served")
    public long getActiveStreams()
    {
        return activeStreams.get();
    }

    @Managed(description = "Pages sent; pages resent on a resumed stream count again")
    @Nested
    public CounterStat getPagesSent()
    {
        return pagesSent;
    }

    @Managed(description = "Serialized bytes of the pages sent; pages resent on a resumed stream count again")
    @Nested
    public CounterStat getBytesSent()
    {
        return bytesSent;
    }

    @Managed(description = "Times a stream announced a ready page its client accepts instead of sending it, since the credit granted did not cover it; each grant the stream sees that still does not cover the page counts again, and a page announced before the first grant counts not at all")
    @Nested
    public CounterStat getCreditStalls()
    {
        return creditStalls;
    }

    @Managed(description = "Streams that sent their completion, and whose client then closed acknowledging every page, or ended its frames cleanly")
    @Nested
    public CounterStat getCompletedStreams()
    {
        return completedStreams;
    }

    @Managed(description = "Streams whose client closed them before their completion, or after it with pages missing, since it closed before it read the completion")
    @Nested
    public CounterStat getClientClosedStreams()
    {
        return clientClosedStreams;
    }

    @Managed(description = "Streams whose client ended its frames without a close before their completion, or whose connection to the client broke before it closed")
    @Nested
    public CounterStat getClientDisconnectedStreams()
    {
        return clientDisconnectedStreams;
    }

    @Managed(description = "Streams whose client sent nothing for three keepalive intervals")
    @Nested
    public CounterStat getClientTimedOutStreams()
    {
        return clientTimedOutStreams;
    }

    @Managed(description = "Streams whose client opened a newer stream, or acknowledged pages past them before they opened")
    @Nested
    public CounterStat getReplacedStreams()
    {
        return replacedStreams;
    }

    @Managed(description = "Streams that reported their task's failure to their client; a failure seen after the client closed counts as a client close")
    @Nested
    public CounterStat getTaskFailedStreams()
    {
        return taskFailedStreams;
    }

    @Managed(description = "Streams whose client's frames broke the protocol")
    @Nested
    public CounterStat getProtocolViolationStreams()
    {
        return protocolViolationStreams;
    }

    @Managed(description = "Streams that failed otherwise, such as on a failed read of the output buffer, a failed write to a client that did not disconnect, or a client that did not end its frames in time once the stream ended")
    @Nested
    public CounterStat getFailedStreams()
    {
        return failedStreams;
    }
}
