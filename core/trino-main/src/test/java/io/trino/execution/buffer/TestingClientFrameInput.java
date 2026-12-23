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

import io.airlift.slice.Slice;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * The frames a client sends to an exchange stream producer, which reads them as the request body.
 */
public final class TestingClientFrameInput
        extends InputStream
{
    private static final byte[] END = new byte[0];
    private static final byte[] BROKEN = new byte[0];

    private final BlockingQueue<byte[]> chunks = new LinkedBlockingQueue<>();
    private final Set<Thread> readers = ConcurrentHashMap.newKeySet();
    private ByteBuffer current = ByteBuffer.allocate(0);
    private boolean ended;

    public void send(Slice frame)
    {
        chunks.add(frame.getBytes());
    }

    /**
     * Ends the request body after the frames sent.
     */
    public void end()
    {
        chunks.add(END);
    }

    /**
     * Breaks the connection after the frames sent, so the next read fails.
     */
    void breakConnection()
    {
        chunks.add(BROKEN);
    }

    /**
     * Whether a thread that read from the input is still running.
     */
    boolean hasLiveReader()
    {
        return readers.stream().anyMatch(Thread::isAlive);
    }

    @Override
    public int read()
            throws IOException
    {
        byte[] buffer = new byte[1];
        if (read(buffer, 0, 1) < 0) {
            return -1;
        }
        return buffer[0] & 0xFF;
    }

    @Override
    public int read(byte[] buffer, int offset, int length)
            throws IOException
    {
        readers.add(Thread.currentThread());
        if (length == 0) {
            return 0;
        }
        while (!current.hasRemaining()) {
            if (ended) {
                return -1;
            }
            byte[] chunk;
            try {
                chunk = chunks.take();
            }
            catch (InterruptedException _) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException();
            }
            if (chunk == BROKEN) {
                throw new IOException("Connection broken");
            }
            if (chunk == END) {
                ended = true;
            }
            current = ByteBuffer.wrap(chunk);
        }
        int count = Math.min(length, current.remaining());
        current.get(buffer, offset, count);
        return count;
    }
}
