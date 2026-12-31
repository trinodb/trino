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
package io.trino.disk;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Device that a disk pool budgets.
 */
public interface DiskDevice
{
    /**
     * Returns a key that is equal for directories on the same device.
     */
    Object key();

    long totalBytes()
            throws IOException;

    /**
     * Returns the bytes that can still be written to the device.
     */
    long usableBytes()
            throws IOException;

    interface Resolver
    {
        /**
         * Returns the device that holds {@code directory}, which may not exist yet.
         */
        DiskDevice resolve(Path directory)
                throws IOException;
    }
}
