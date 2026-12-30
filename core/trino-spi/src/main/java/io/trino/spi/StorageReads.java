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
package io.trino.spi;

import static java.util.Objects.requireNonNull;

/// Tells the engine when the current thread waits for a read from storage.
///
/// A thread that waits for storage needs no processor, so the engine can run other work until the
/// read ends. Report only reads that leave the machine: a read of a local cache is over before other
/// work gets anywhere.
@Unstable
public final class StorageReads
{
    /// A read that the engine does nothing about
    public static final Read UNOBSERVED = () -> {};

    private static final ThreadLocal<Listener> LISTENER = new ThreadLocal<>();

    private StorageReads() {}

    /// Reports that the current thread starts to wait for this many bytes. Close the result on the same
    /// thread once the wait ends. A read started before that is part of this one. This never blocks and
    /// never fails the read, so the caller may hold locks.
    public static Read start(long bytes)
    {
        if (bytes < 0) {
            throw new IllegalArgumentException("bytes is negative");
        }
        Listener listener = LISTENER.get();
        if (listener == null) {
            return UNOBSERVED;
        }
        return listener.readStarted(bytes);
    }

    /// Runs a task that reports the reads of the current thread to the listener. The engine uses this for
    /// the threads of splits, and a reader for its own threads that read ahead for a split.
    public static void runWithListener(Listener listener, Runnable task)
    {
        requireNonNull(listener, "listener is null");
        LISTENER.set(listener);
        try {
            task.run();
        }
        finally {
            LISTENER.remove();
        }
    }

    @FunctionalInterface
    public interface Listener
    {
        /// Must not throw. Returns [StorageReads#UNOBSERVED] if there is nothing to do when the read ends.
        Read readStarted(long bytes);
    }

    @FunctionalInterface
    public interface Read
            extends AutoCloseable
    {
        /// Closing a read again has no effect.
        @Override
        void close();
    }
}
