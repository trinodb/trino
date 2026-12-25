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
package io.trino.spi.spill;

import java.io.IOException;
import java.util.Collection;

/**
 * Object storage that spilled data moves to when a worker runs short of local disk.
 * The engine picks the keys, encrypts the data, and deletes the objects it no longer
 * needs. Objects that a crash leaves behind are up to the storage to expire.
 * <p>
 * A key is a relative path: segments separated by {@code /}, none of them empty,
 * {@code .} or {@code ..}.
 * <p>
 * Many threads use the store at the same time. One thread at a time uses an output or
 * an input.
 */
public interface SpillObjectStore
{
    /**
     * Starts an object under a key that has not been used before. The object can be read
     * only after the output is closed. When this fails, the engine neither aborts nor
     * deletes the object, so the store must leave nothing behind.
     */
    SpillObjectOutput createObject(String key)
            throws IOException;

    /**
     * Opens a complete object of the given length. The object may have been written by
     * another node.
     */
    SpillObjectInput openObject(String key, long length)
            throws IOException;

    /**
     * Deletes objects, ignoring those that do not exist. One object that cannot be deleted
     * does not keep the others from being deleted. The call then fails, and can be repeated
     * with the same keys. A call may bring up to 1,000 keys, and a store whose provider takes
     * fewer in one request splits them.
     */
    void deleteObjects(Collection<String> keys)
            throws IOException;

    /**
     * The most memory one open {@link SpillObjectOutput} may use for data that is not
     * uploaded yet, or zero when outputs do not buffer. The engine uses this to limit the
     * memory of the outputs it has open at the same time. It asks often, so the answer must
     * not take any IO.
     */
    long outputBufferBytes();

    /**
     * The most memory one open {@link SpillObjectInput} may use during a read besides the
     * destination, as a multiple of the bytes of that read, or zero when it reads straight
     * into the destination. A client that collects a read in an array that doubles as it
     * grows, and then copies it to one of the exact size, needs up to three times the read.
     * A client that puts a read in one buffer of its own needs one. The engine uses this to
     * limit the memory of the reads it has under way at the same time. It asks often, so the
     * answer must not take any IO.
     */
    int inputBufferFactor();

    /**
     * Shuts down the store by releasing any held resources such as threads, sockets, etc.
     * The engine first waits a few seconds for requests under way. Requests that take longer,
     * and calls that release an output or an input, may still arrive afterwards. They may
     * fail, but must not block.
     */
    default void shutdown() {}
}
