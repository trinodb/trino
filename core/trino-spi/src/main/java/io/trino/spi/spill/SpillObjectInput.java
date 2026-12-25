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

import java.io.Closeable;
import java.io.IOException;

/**
 * Reads byte ranges of one object.
 */
public interface SpillObjectInput
        extends Closeable
{
    /**
     * Reads exactly the given range of the object, in one request where the storage allows.
     *
     * @throws IOException if the object ends before the range does, or cannot be read
     */
    void readFully(long position, byte[] buffer, int offset, int length)
            throws IOException;
}
