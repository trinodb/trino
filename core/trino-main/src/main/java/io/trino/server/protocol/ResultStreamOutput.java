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

import io.airlift.slice.Slices;
import io.airlift.units.Duration;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.server.protocol.ResultStreamEncoder.Frame;

import java.io.IOException;
import java.io.OutputStream;

import static io.trino.client.ResultStreamFormat.FRAME_HEADER_SIZE;
import static io.trino.client.ResultStreamFormat.MAGIC;
import static io.trino.client.ResultStreamFormat.PADDING;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Writes the messages of a result stream to the response.
public final class ResultStreamOutput
{
    // The response is held back until it has this many bytes, even when it is flushed
    private static final int RESPONSE_BUFFER_SIZE = 8192;

    /// Most interactive queries have rows before this, so their stream starts with the rows.
    private static final long FIRST_STATUS_MILLIS = 100;
    /// How often a client hears about a running query, which also keeps the connection open.
    private static final long STATUS_MILLIS = 1000;

    private final OutputStream output;
    private final long startNanos = System.nanoTime();
    private long writtenBytes;
    private boolean flushNeeded;
    private boolean flushed;

    ResultStreamOutput(OutputStream output)
            throws IOException
    {
        this.output = requireNonNull(output, "output is null");
        write(new byte[] {(byte) MAGIC, (byte) (MAGIC >>> 8), (byte) (MAGIC >>> 16), (byte) (MAGIC >>> 24)});
        flushNeeded = false;
    }

    public void write(byte[] bytes)
            throws IOException
    {
        output.write(bytes);
        writtenBytes += bytes.length;
        flushNeeded = true;
    }

    public void flush()
            throws IOException
    {
        if (!flushNeeded) {
            return;
        }
        if (writtenBytes < RESPONSE_BUFFER_SIZE) {
            writePadding(max(0, RESPONSE_BUFFER_SIZE - toIntExact(writtenBytes) - FRAME_HEADER_SIZE));
        }
        output.flush();
        flushNeeded = false;
        flushed = true;
    }

    /// Keeps the connection open, and lets the client respond, while there is no message to send.
    public void writeKeepalive()
            throws IOException
    {
        writePadding(0);
        flush();
    }

    private void writePadding(int size)
            throws IOException
    {
        byte[] padding = new byte[FRAME_HEADER_SIZE + size];
        new Frame(PADDING, Compression.NONE, Slices.allocate(size), size, 0).writeTo(Slices.wrappedBuffer(padding), 0);
        write(padding);
    }

    public boolean isFlushNeeded()
    {
        return flushNeeded;
    }

    /// How long to wait for rows before the client gets a status instead.
    public Duration statusWait()
    {
        if (flushed) {
            return new Duration(STATUS_MILLIS, MILLISECONDS);
        }
        return new Duration(max(0, MILLISECONDS.toNanos(FIRST_STATUS_MILLIS) - (System.nanoTime() - startNanos)), NANOSECONDS);
    }
}
