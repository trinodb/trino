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
package io.trino.parquet;

import io.airlift.slice.Slice;

import java.io.IOException;
import java.io.UncheckedIOException;

public interface ChunkReader
{
    long getDiskOffset();

    /**
     * Position in the file of the read which returns this chunk. Chunks with the same position are read together.
     */
    default long getReadOffset()
    {
        return getDiskOffset();
    }

    /**
     * Starts reading the chunk without waiting for it, if the data source can do that now.
     * Does nothing if the chunk was read, is being read, or was freed.
     *
     * @param soon whether the chunk is expected to be needed soon, false to leave part of the space for prefetches of chunks that are
     */
    default void prefetch(boolean soon) {}

    /**
     * Returns whether the chunk was read or is being read. Stays true once it is.
     */
    default boolean isReadStarted()
    {
        return false;
    }

    Slice read()
            throws IOException;

    default Slice readUnchecked()
    {
        try {
            return read();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void free();
}
