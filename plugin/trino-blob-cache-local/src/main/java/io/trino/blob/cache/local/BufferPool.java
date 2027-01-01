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
package io.trino.blob.cache.local;

import com.google.errorprone.annotations.ThreadSafe;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static java.lang.Math.min;

/**
 * Direct buffers for file access. Reading a file into an array makes the JDK copy the data through
 * a direct buffer of its own. Checking the data in this buffer avoids another copy.
 * <p>
 * A thread normally gets back the buffer it used before. The number of direct buffers is limited, as
 * they are only freed by a garbage collection. Threads beyond that get a heap buffer sized to their transfer.
 */
@ThreadSafe
final class BufferPool
{
    private static final int SLOTS = 256;
    // Slots to look at before creating another buffer
    private static final int PROBES = 4;
    // Keeps the slots of different threads in different cache lines
    private static final int SLOT_STRIDE = 16;

    private final int bufferSize;
    private final AtomicReferenceArray<ByteBuffer> buffers = new AtomicReferenceArray<>(SLOTS * SLOT_STRIDE);
    private final AtomicInteger directBuffers = new AtomicInteger();

    BufferPool(int bufferSize)
    {
        this.bufferSize = bufferSize;
    }

    /**
     * Returns a pooled direct buffer of the configured buffer size or, when none is available,
     * a heap buffer sized to the transfer, up to the configured buffer size.
     */
    ByteBuffer take(long transferSize)
    {
        for (int probe = 0; probe < SLOTS; probe++) {
            if (probe == PROBES && directBuffers.get() < SLOTS) {
                if (directBuffers.incrementAndGet() <= SLOTS) {
                    return ByteBuffer.allocateDirect(bufferSize);
                }
                directBuffers.decrementAndGet();
            }
            int slot = slot(probe);
            if (buffers.getPlain(slot) != null) {
                ByteBuffer buffer = buffers.getAndSet(slot, null);
                if (buffer != null) {
                    return buffer;
                }
            }
        }
        return ByteBuffer.allocate((int) min(bufferSize, transferSize));
    }

    void release(ByteBuffer buffer)
    {
        if (!buffer.isDirect()) {
            return;
        }
        // There are at least as many slots as direct buffers, so one is free
        for (int probe = 0; ; probe++) {
            if (buffers.compareAndSet(slot(probe), null, buffer)) {
                return;
            }
        }
    }

    private static int slot(int probe)
    {
        return (int) ((Thread.currentThread().threadId() + probe) % SLOTS) * SLOT_STRIDE;
    }
}
