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
import java.io.OutputStream;

/**
 * Writes one object. Closing the output commits the object, and only then can it be read.
 */
public abstract class SpillObjectOutput
        extends OutputStream
{
    /**
     * Releases this output and discards the data written to it, without creating the object.
     * This method has no effect after the output was closed successfully or aborted. After a
     * close that failed, it releases whatever the output still holds. The object may exist
     * nevertheless, and the engine deletes its key.
     */
    public abstract void abort()
            throws IOException;
}
