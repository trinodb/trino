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
package io.trino.client.spooling;

import java.io.IOException;
import java.io.InputStream;
import java.util.function.Consumer;

public interface SegmentLoader
        extends AutoCloseable
{
    InputStream load(SpooledSegment segment)
            throws IOException;

    /**
     * Loads the segment, letting the caller abort the load from another thread.
     * <p>
     * Before blocking, the loader passes {@code cancelHandler} an action that makes
     * this call, and later reads of the returned stream, fail promptly. The action may be
     * run at any time and from any thread. The stream is used and closed by one thread at
     * a time, and never closed while another thread reads it.
     * <p>
     * A caller that closes its result set waits for a load it cannot abort. The default
     * implementation never calls the handler, so its loads are of that kind.
     */
    default InputStream load(SpooledSegment segment, Consumer<Runnable> cancelHandler)
            throws IOException
    {
        return load(segment);
    }

    void acknowledge(SpooledSegment segment)
            throws IOException;
}
